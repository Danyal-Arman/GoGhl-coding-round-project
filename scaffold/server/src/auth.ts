import { createHash, randomBytes } from 'node:crypto';
import { type Express, type Request, type RequestHandler, type Response } from 'express';
import { createRemoteJWKSet, jwtVerify } from 'jose';
import type { Db, Document } from 'mongodb';
import type { Redis } from 'ioredis';
import { config } from './config.js';

const SESSION_COOKIE = 'switchboard_session';
const SESSION_TTL_SECONDS = 60 * 60 * 24 * 7;
const STATE_TTL_SECONDS = 600;

export type WorkspaceMembership = { id: string; role: 'admin' | 'agent' };
export type UserSession = {
  sub: string;
  workspaces: WorkspaceMembership[];
  expires_at: Date;
};

type OidcMetadata = {
  issuer: string;
  authorization_endpoint: string;
  token_endpoint: string;
  jwks_uri: string;
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asyncRoute(handler: (req: Request, res: Response) => Promise<void>): RequestHandler {
  return (req, res, next) => {
    void handler(req, res).catch(next);
  };
}

function cookieValue(cookieHeader: string | undefined, name: string): string | undefined {
  for (const part of cookieHeader?.split(';') ?? []) {
    const separator = part.indexOf('=');
    if (separator < 0 || part.slice(0, separator).trim() !== name) continue;
    try {
      return decodeURIComponent(part.slice(separator + 1).trim());
    } catch (error) {
      if (error instanceof URIError) return undefined;
      throw error;
    }
  }
  return undefined;
}

async function getOidcMetadata(): Promise<OidcMetadata> {
  const issuer = config.oidc.issuer.replace(/\/+$/, '');
  const response = await fetch(`${issuer}/.well-known/openid-configuration`, {
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) throw new Error(`OIDC discovery failed with HTTP ${response.status}`);
  const body: unknown = await response.json();
  if (
    !isRecord(body) ||
    body.issuer !== issuer ||
    typeof body.authorization_endpoint !== 'string' ||
    typeof body.token_endpoint !== 'string' ||
    typeof body.jwks_uri !== 'string'
  ) {
    throw new Error('OIDC discovery document is invalid');
  }
  return body as OidcMetadata;
}

function membershipsFromClaim(value: unknown): WorkspaceMembership[] {
  if (!Array.isArray(value)) throw new Error('ID token is missing the workspaces claim');
  const memberships: WorkspaceMembership[] = [];
  for (const entry of value) {
    if (
      isRecord(entry) &&
      typeof entry.id === 'string' &&
      entry.id.length > 0 &&
      (entry.role === 'admin' || entry.role === 'agent')
    ) {
      memberships.push({ id: entry.id, role: entry.role });
    }
  }
  return memberships;
}

export async function findSession(db: Db, cookieHeader: string | undefined): Promise<UserSession | undefined> {
  const id = cookieValue(cookieHeader, SESSION_COOKIE);
  if (!id) return undefined;
  const session = await db.collection<Document & { _id: string }>('sessions').findOne({
    _id: id,
    expires_at: { $gt: new Date() },
  });
  if (
    !session ||
    typeof session.sub !== 'string' ||
    !Array.isArray(session.workspaces) ||
    !(session.expires_at instanceof Date)
  ) {
    return undefined;
  }
  return {
    sub: session.sub,
    workspaces: session.workspaces as WorkspaceMembership[],
    expires_at: session.expires_at,
  };
}

export function registerAuthRoutes(app: Express, db: Db, redis: Redis): void {
  app.get(
    '/auth/login',
    asyncRoute(async (_req, res) => {
      const metadata = await getOidcMetadata();
      const state = randomBytes(32).toString('base64url');
      const nonce = randomBytes(32).toString('base64url');
      const verifier = randomBytes(32).toString('base64url');
      const challenge = createHash('sha256').update(verifier).digest('base64url');
      await redis.set(
        `switchboard:oidc:state:${state}`,
        JSON.stringify({ nonce, verifier }),
        'EX',
        STATE_TTL_SECONDS,
      );

      const authorization = new URL(metadata.authorization_endpoint);
      authorization.searchParams.set('client_id', config.oidc.clientId);
      authorization.searchParams.set('redirect_uri', config.oidc.redirectUri);
      authorization.searchParams.set('response_type', 'code');
      authorization.searchParams.set('scope', 'openid profile email');
      authorization.searchParams.set('state', state);
      authorization.searchParams.set('nonce', nonce);
      authorization.searchParams.set('code_challenge', challenge);
      authorization.searchParams.set('code_challenge_method', 'S256');
      res.redirect(302, authorization.toString());
    }),
  );

  app.get(
    '/auth/callback',
    asyncRoute(async (req, res) => {
      const state = req.query.state;
      const code = req.query.code;
      if (typeof state !== 'string' || typeof code !== 'string' || !code) {
        res.status(400).send('Invalid OIDC callback');
        return;
      }

      const stateKey = `switchboard:oidc:state:${state}`;
      const saved = await redis.eval(
        "local value = redis.call('GET', KEYS[1]); if value then redis.call('DEL', KEYS[1]); end; return value",
        1,
        stateKey,
      );
      if (typeof saved !== 'string') {
        res.status(400).send('Invalid or expired OIDC state');
        return;
      }

      const stateData: unknown = JSON.parse(saved);
      if (!isRecord(stateData) || typeof stateData.nonce !== 'string' || typeof stateData.verifier !== 'string') {
        throw new Error('Stored OIDC state is invalid');
      }

      const metadata = await getOidcMetadata();
      const tokenResponse = await fetch(metadata.token_endpoint, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: new URLSearchParams({
          grant_type: 'authorization_code',
          code,
          redirect_uri: config.oidc.redirectUri,
          client_id: config.oidc.clientId,
          client_secret: config.oidc.clientSecret,
          code_verifier: stateData.verifier,
        }),
        signal: AbortSignal.timeout(10_000),
      });
      if (!tokenResponse.ok) throw new Error(`OIDC token exchange failed with HTTP ${tokenResponse.status}`);
      const tokenBody: unknown = await tokenResponse.json();
      if (!isRecord(tokenBody) || typeof tokenBody.id_token !== 'string') {
        throw new Error('OIDC token response did not contain an ID token');
      }

      const jwks = createRemoteJWKSet(new URL(metadata.jwks_uri));
      const { payload } = await jwtVerify(tokenBody.id_token, jwks, {
        issuer: metadata.issuer,
        audience: config.oidc.clientId,
      });
      if (payload.nonce !== stateData.nonce || typeof payload.sub !== 'string' || !payload.sub) {
        res.status(401).send('Invalid ID token');
        return;
      }

      const workspaces = membershipsFromClaim(payload.workspaces);
      const sessionId = randomBytes(32).toString('base64url');
      const expiresAt = new Date(Date.now() + SESSION_TTL_SECONDS * 1000);
      await db.collection<{
        _id: string;
        sub: string;
        workspaces: WorkspaceMembership[];
        created_at: Date;
        expires_at: Date;
      }>('sessions').insertOne({
        _id: sessionId,
        sub: payload.sub,
        workspaces,
        created_at: new Date(),
        expires_at: expiresAt,
      });

      res.cookie(SESSION_COOKIE, sessionId, {
        httpOnly: true,
        sameSite: 'lax',
        secure: config.sessionCookieSecure,
        path: '/',
        maxAge: SESSION_TTL_SECONDS * 1000,
      });
      res.redirect(302, config.webOrigin);
    }),
  );

  app.get(
    '/api/me',
    asyncRoute(async (req, res) => {
      const session = await findSession(db, req.get('cookie'));
      if (!session) {
        res.sendStatus(401);
        return;
      }
      res.json({ sub: session.sub, workspaces: session.workspaces });
    }),
  );
}
