import express, { type Express, type Request, type RequestHandler, type Response } from 'express';
import type { Redis } from 'ioredis';
import { MongoServerError, type Db } from 'mongodb';
import { config } from './config.js';
import { ensureConversation } from './db.js';

type ContactSnapshot = {
  inbound: string[];
  assignee: string | null;
};

type WorkspaceSnapshot = {
  contacts: Record<string, ContactSnapshot>;
  outbound: Record<string, string>;
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

function hasWorkspace(workspace: string): boolean {
  return Object.prototype.hasOwnProperty.call(config.pigeon.apiKeys, workspace);
}

function asyncRoute(handler: (req: Request, res: Response) => Promise<void>): RequestHandler {
  return (req, res, next) => {
    void handler(req, res).catch(next);
  };
}

async function clearRedisApplicationData(redis: Redis): Promise<void> {
  let cursor = '0';
  do {
    const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', 'switchboard:*', 'COUNT', 500);
    if (keys.length > 0) await redis.del(...keys);
    cursor = nextCursor;
  } while (cursor !== '0');
}

function getContact(
  workspace: WorkspaceSnapshot,
  contact: string,
): ContactSnapshot {
  if (!Object.prototype.hasOwnProperty.call(workspace.contacts, contact)) {
    workspace.contacts[contact] = { inbound: [], assignee: null };
  }
  return workspace.contacts[contact];
}

export function registerGraderRoutes(app: Express, db: Db, redis: Redis): void {
  const router = express.Router();

  router.use((req, res, next) => {
    if (req.get('x-grader-token') !== config.graderToken) {
      res.sendStatus(401);
      return;
    }
    next();
  });
  router.use(express.json({ limit: '64kb' }));

  router.post(
    '/reset',
    asyncRoute(async (_req, res) => {
      await Promise.all(
        [
          'conversations',
          'inbound_messages',
          'outbound_messages',
          'webhook_events',
          'realtime_events',
          'realtime_counters',
        ].map((name) =>
          db.collection(name).deleteMany({}),
        ),
      );
      await clearRedisApplicationData(redis);
      res.sendStatus(200);
    }),
  );

  router.get(
    '/snapshot',
    asyncRoute(async (_req, res) => {
      const workspaceIds = Object.keys(config.pigeon.apiKeys);
      const workspaces: Record<string, WorkspaceSnapshot> = Object.create(null);
      for (const workspace of workspaceIds) {
        workspaces[workspace] = {
          contacts: Object.create(null) as Record<string, ContactSnapshot>,
          outbound: Object.create(null) as Record<string, string>,
        };
      }

      const conversations = await db
        .collection('conversations')
        .find({ workspace: { $in: workspaceIds } })
        .toArray();
      for (const conversation of conversations) {
        if (typeof conversation.workspace !== 'string' || typeof conversation.contact !== 'string') continue;
        const workspace = workspaces[conversation.workspace];
        if (!workspace) continue;
        getContact(workspace, conversation.contact).assignee =
          typeof conversation.assignee === 'string' ? conversation.assignee : null;
      }

      const inbound = await db
        .collection('inbound_messages')
        .find({ workspace: { $in: workspaceIds } })
        .sort({ occurred_at: 1, received_at: 1, message_id: 1 })
        .toArray();
      for (const message of inbound) {
        if (
          typeof message.workspace !== 'string' ||
          typeof message.contact !== 'string' ||
          typeof message.message_id !== 'string'
        ) {
          continue;
        }
        const workspace = workspaces[message.workspace];
        if (workspace) getContact(workspace, message.contact).inbound.push(message.message_id);
      }

      const outbound = await db
        .collection('outbound_messages')
        .find({ workspace: { $in: workspaceIds } })
        .toArray();
      for (const message of outbound) {
        if (
          typeof message.workspace !== 'string' ||
          typeof message.client_ref !== 'string' ||
          typeof message.status !== 'string'
        ) {
          continue;
        }
        const workspace = workspaces[message.workspace];
        if (workspace) workspace.outbound[message.client_ref] = message.status;
      }

      res.json({ workspaces });
    }),
  );

  router.post(
    '/reply',
    asyncRoute(async (req, res) => {
      const body: unknown = req.body;
      if (
        !isRecord(body) ||
        !isNonEmptyString(body.workspace) ||
        !isNonEmptyString(body.contact) ||
        typeof body.text !== 'string' ||
        !isNonEmptyString(body.client_ref)
      ) {
        res.sendStatus(400);
        return;
      }

      const { workspace, contact, text, client_ref: clientRef } = body;
      if (!hasWorkspace(workspace)) {
        res.sendStatus(400);
        return;
      }

      const outbound = db.collection('outbound_messages');
      const existing = await outbound.findOne({ client_ref: clientRef }, { projection: { workspace: 1 } });
      if (existing) {
        res.sendStatus(existing.workspace === workspace ? 202 : 409);
        return;
      }

      await ensureConversation(db, workspace, contact);
      try {
        await outbound.insertOne({
          workspace,
          client_ref: clientRef,
          contact,
          text,
          status: 'queued',
          attempts: 0,
          next_attempt_at: new Date(),
          created_at: new Date(),
        });
      } catch (error) {
        if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
        const duplicate = await outbound.findOne(
          { client_ref: clientRef },
          { projection: { workspace: 1 } },
        );
        if (!duplicate) throw error;
        res.sendStatus(duplicate.workspace === workspace ? 202 : 409);
        return;
      }

      res.sendStatus(202);
    }),
  );

  router.post(
    '/claim',
    asyncRoute(async (req, res) => {
      const body: unknown = req.body;
      if (
        !isRecord(body) ||
        !isNonEmptyString(body.workspace) ||
        !isNonEmptyString(body.contact) ||
        !isNonEmptyString(body.agent)
      ) {
        res.sendStatus(400);
        return;
      }

      const { workspace, contact, agent } = body;
      if (!hasWorkspace(workspace)) {
        res.sendStatus(400);
        return;
      }

      const now = new Date();
      let claimed = false;
      try {
        const result = await db.collection('conversations').updateOne(
          {
            workspace,
            contact,
            $or: [{ assignee: null }, { assignee: agent }],
          },
          {
            $set: { assignee: agent, updated_at: now },
            $setOnInsert: { workspace, contact, created_at: now },
          },
          { upsert: true },
        );
        claimed = result.matchedCount === 1 || result.upsertedCount === 1;
      } catch (error) {
        if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
      }

      if (!claimed) {
        const conversation = await db.collection('conversations').findOne(
          { workspace, contact },
          { projection: { assignee: 1 } },
        );
        claimed = conversation?.assignee === agent;
      }
      res.sendStatus(claimed ? 200 : 409);
    }),
  );

  app.use('/__grader', router);
  app.use(
    '/__grader',
    (
      error: unknown,
      _req: Request,
      res: Response,
      _next: express.NextFunction,
    ) => {
      const status =
        isRecord(error) &&
        typeof error.status === 'number' &&
        error.status >= 400 &&
        error.status < 500
          ? error.status
          : 500;
      if (status === 500) console.error('Grader endpoint failed', error);
      res.sendStatus(status);
    },
  );
}
