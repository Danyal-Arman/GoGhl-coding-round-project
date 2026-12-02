import { createHmac, timingSafeEqual } from 'node:crypto';
import express, { type Express } from 'express';
import type { Db } from 'mongodb';
import type { Redis } from 'ioredis';
import { config } from './config.js';
import { ensureConversation } from './db.js';
import { recordChange } from './realtime.js';

type PigeonEvent = {
  id: string;
  type: string;
  workspace: string;
  occurred_at?: unknown;
  data?: Record<string, unknown>;
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function isDuplicateKeyError(error: unknown): boolean {
  return isRecord(error) && error.code === 11000;
}

function verifySignature(header: string | undefined, rawBody: Buffer): boolean {
  const match = header?.match(/^t=(\d+),v1=([a-fA-F0-9]{64})$/);
  if (!match) return false;

  const timestamp = Number(match[1]);
  if (!Number.isSafeInteger(timestamp) || Date.now() / 1000 - timestamp > 300) {
    return false;
  }

  const supplied = Buffer.from(match[2], 'hex');
  const expected = createHmac('sha256', config.pigeon.webhookSecret)
    .update(`${match[1]}.`)
    .update(rawBody)
    .digest();

  return supplied.length === expected.length && timingSafeEqual(supplied, expected);
}

function parseEvent(rawBody: Buffer): PigeonEvent | undefined {
  let value: unknown;
  try {
    value = JSON.parse(rawBody.toString('utf8'));
  } catch {
    return undefined;
  }

  if (
    !isRecord(value) ||
    !isNonEmptyString(value.id) ||
    !isNonEmptyString(value.type) ||
    !isNonEmptyString(value.workspace)
  ) {
    return undefined;
  }

  return value as PigeonEvent;
}

export function registerPigeonWebhook(app: Express, db: Db, redis: Redis): void {
  app.post(
    '/webhooks/pigeon',
    express.raw({ type: () => true, limit: '1mb', inflate: false }),
    async (req, res) => {
      const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
      if (!verifySignature(req.get('x-pigeon-signature'), rawBody)) {
        res.sendStatus(401);
        return;
      }

      if (!Buffer.isBuffer(req.body)) {
        res.sendStatus(400);
        return;
      }

      const event = parseEvent(rawBody);
      if (!event) {
        res.sendStatus(400);
        return;
      }

      const headerEventId = req.get('x-pigeon-event-id');
      if (headerEventId && headerEventId !== event.id) {
        res.sendStatus(400);
        return;
      }

      if (!Object.prototype.hasOwnProperty.call(config.pigeon.apiKeys, event.workspace)) {
        res.sendStatus(204);
        return;
      }

      const events = db.collection('webhook_events');
      try {
        if (await events.findOne({ event_id: event.id }, { projection: { _id: 1 } })) {
          res.sendStatus(204);
          return;
        }

        let change:
          | { type: 'message.inbound'; contact: string; message_id: string }
          | { type: 'message.status'; contact: string; client_ref: string; status: string }
          | undefined;
        if (event.type === 'message.inbound') {
          const data = event.data;
          if (
            !isRecord(data) ||
            !isNonEmptyString(data.message_id) ||
            !isNonEmptyString(data.from) ||
            typeof data.text !== 'string'
          ) {
            res.sendStatus(400);
            return;
          }

          let inserted = false;
          try {
            await db.collection('inbound_messages').insertOne({
              workspace: event.workspace,
              message_id: data.message_id,
              contact: data.from,
              text: data.text,
              occurred_at: event['occurred_at'],
              received_at: new Date(),
            });
            inserted = true;
          } catch (error) {
            if (!isDuplicateKeyError(error)) throw error;
          }
          await ensureConversation(db, event.workspace, data.from);
          if (inserted) {
            change = {
              type: 'message.inbound',
              contact: data.from,
              message_id: data.message_id,
            };
          }
        } else if (event.type === 'message.status') {
          const data = event.data;
          if (!isRecord(data) || !isNonEmptyString(data.client_ref) || !isNonEmptyString(data.status)) {
            res.sendStatus(400);
            return;
          }

          if (data.status === 'sent' || data.status === 'delivered' || data.status === 'failed') {
            const outbound = db.collection('outbound_messages');
            const existing = await outbound.findOne(
              { workspace: event.workspace, client_ref: data.client_ref },
              { projection: { contact: 1 } },
            );
            const result = await outbound.updateOne(
              {
                workspace: event.workspace,
                client_ref: data.client_ref,
                status: { $nin: ['delivered', 'failed'] },
              },
              { $set: { status: data.status, status_updated_at: new Date() } },
            );
            if (
              result.modifiedCount === 1 &&
              existing &&
              typeof existing.contact === 'string'
            ) {
              change = {
                type: 'message.status',
                contact: existing.contact,
                client_ref: data.client_ref,
                status: data.status,
              };
            }
          }
        } else {
          res.sendStatus(204);
          return;
        }

        try {
          await events.insertOne({
            event_id: event.id,
            workspace: event.workspace,
            type: event.type,
            payload: rawBody.toString('utf8'),
            received_at: new Date(),
          });
        } catch (error) {
          if (!isDuplicateKeyError(error)) throw error;
        }

        if (change) await recordChange(db, redis, event.workspace, change, event.id);
        res.sendStatus(204);
      } catch (error) {
        console.error('Failed to store Pigeon webhook', error);
        res.sendStatus(503);
      }
    },
  );

  app.use(
    '/webhooks/pigeon',
    (
      error: unknown,
      _req: express.Request,
      res: express.Response,
      _next: express.NextFunction,
    ) => {
      console.error('Failed to read Pigeon webhook body', error);
      res.sendStatus(400);
    },
  );
}
