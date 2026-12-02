import express, { type Express, type Request, type RequestHandler, type Response } from 'express';
import { randomUUID } from 'node:crypto';
import type { Db } from 'mongodb';
import type { Redis } from 'ioredis';
import { ensureConversation } from './db.js';
import { findSession } from './auth.js';
import { recordChange } from './realtime.js';

function asyncRoute(handler: (req: Request, res: Response) => Promise<void>): RequestHandler {
  return (req, res, next) => {
    void handler(req, res).catch(next);
  };
}

function workspaceId(req: Request): string | undefined {
  const value = req.query.workspace;
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

async function authorizeWorkspace(
  db: Db,
  req: Request,
  res: Response,
): Promise<{ sub: string; workspace: string } | undefined> {
  const session = await findSession(db, req.get('cookie'));
  if (!session) {
    res.sendStatus(401);
    return undefined;
  }
  const workspace = workspaceId(req);
  if (!workspace) {
    res.sendStatus(400);
    return undefined;
  }
  if (!session.workspaces.some((membership) => membership.id === workspace)) {
    res.sendStatus(403);
    return undefined;
  }
  return { sub: session.sub, workspace };
}

function contactParam(req: Request): string | undefined {
  return typeof req.params.contact === 'string' && req.params.contact.length > 0
    ? req.params.contact
    : undefined;
}

export function registerApiRoutes(app: Express, db: Db, redis: Redis): void {
  app.get(
    '/api/conversations',
    asyncRoute(async (req, res) => {
      const access = await authorizeWorkspace(db, req, res);
      if (!access) return;
      const conversations = await db
        .collection('conversations')
        .find({ workspace: access.workspace })
        .sort({ updated_at: -1, created_at: -1, contact: 1 })
        .toArray();
      res.json({ conversations });
    }),
  );

  app.get(
    '/api/conversations/:contact/messages',
    asyncRoute(async (req, res) => {
      const access = await authorizeWorkspace(db, req, res);
      if (!access) return;
      const contact = contactParam(req);
      if (!contact) {
        res.sendStatus(400);
        return;
      }
      const conversation = await db.collection('conversations').findOne(
        { workspace: access.workspace, contact },
        { projection: { _id: 1 } },
      );
      if (!conversation) {
        res.sendStatus(404);
        return;
      }

      const [inbound, outbound] = await Promise.all([
        db.collection('inbound_messages').find({ workspace: access.workspace, contact }).toArray(),
        db.collection('outbound_messages').find({ workspace: access.workspace, contact }).toArray(),
      ]);
      const messages = [
        ...inbound.map((message) => ({
          id: message.message_id,
          direction: 'inbound',
          text: message.text,
          status: 'received',
          created_at: message.occurred_at ?? message.received_at,
        })),
        ...outbound.map((message) => ({
          id: message.client_ref,
          direction: 'outbound',
          text: message.text,
          status: message.status,
          created_at: message.created_at,
        })),
      ].sort((a, b) => {
        const timeA = new Date(a.created_at).getTime();
        const timeB = new Date(b.created_at).getTime();
        return (Number.isFinite(timeA) ? timeA : 0) - (Number.isFinite(timeB) ? timeB : 0);
      });
      res.json({ messages });
    }),
  );

  app.post(
    '/api/conversations/:contact/reply',
    express.json({ limit: '64kb' }),
    asyncRoute(async (req, res) => {
      const access = await authorizeWorkspace(db, req, res);
      if (!access) return;
      const contact = contactParam(req);
      const text = req.body?.text;
      if (!contact || typeof text !== 'string' || !text.trim()) {
        res.sendStatus(400);
        return;
      }

      const clientRef = randomUUID();
      await ensureConversation(db, access.workspace, contact);
      await db.collection('outbound_messages').insertOne({
        workspace: access.workspace,
        client_ref: clientRef,
        contact,
        text,
        status: 'queued',
        attempts: 0,
        next_attempt_at: new Date(),
        created_at: new Date(),
      });
      await recordChange(db, redis, access.workspace, {
        type: 'message.status',
        contact,
        client_ref: clientRef,
        status: 'queued',
      });
      res.status(202).json({ client_ref: clientRef, status: 'queued' });
    }),
  );

  app.post(
    '/api/conversations/:contact/claim',
    asyncRoute(async (req, res) => {
      const access = await authorizeWorkspace(db, req, res);
      if (!access) return;
      const contact = contactParam(req);
      if (!contact) {
        res.sendStatus(400);
        return;
      }
      await ensureConversation(db, access.workspace, contact);
      const result = await db.collection('conversations').updateOne(
        { workspace: access.workspace, contact, assignee: null },
        { $set: { assignee: access.sub, updated_at: new Date() } },
      );
      if (result.matchedCount === 1) {
        await recordChange(db, redis, access.workspace, {
          type: 'conversation.assigned',
          contact,
          assignee: access.sub,
        });
      } else {
        const current = await db.collection('conversations').findOne(
          { workspace: access.workspace, contact },
          { projection: { assignee: 1 } },
        );
        if (current?.assignee !== access.sub) {
          res.sendStatus(409);
          return;
        }
      }
      res.json({ contact, assignee: access.sub });
    }),
  );

  for (const [action, isClosed] of [['close', true], ['reopen', false]] as const) {
    app.post(
      `/api/conversations/:contact/${action}`,
      asyncRoute(async (req, res) => {
        const access = await authorizeWorkspace(db, req, res);
        if (!access) return;
        const contact = contactParam(req);
        if (!contact) {
          res.sendStatus(400);
          return;
        }
        const update = isClosed
          ? {
              $set: { status: 'closed', closed_at: new Date(), updated_at: new Date() },
            }
          : {
              $set: { status: 'open', updated_at: new Date() },
              $unset: { closed_at: '' },
            };
        const result = await db.collection('conversations').updateOne(
          { workspace: access.workspace, contact },
          update,
        );
        if (result.matchedCount === 0) {
          res.sendStatus(404);
          return;
        }
        res.json({ contact, status: isClosed ? 'closed' : 'open' });
      }),
    );
  }
}
