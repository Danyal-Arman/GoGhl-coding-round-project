import express from 'express';
import { createServer } from 'node:http';
import { Redis } from 'ioredis';
import { config } from './config.js';
import { ensureIndexes, getDb } from './db.js';
import { registerGraderRoutes } from './grader.js';
import { startOutboundWorker } from './outbound.js';
import { registerPigeonWebhook } from './webhook.js';

const app = express();

app.get('/healthz', (_req, res) => {
  res.json({ ok: true });
});

async function start(): Promise<void> {
  const db = await getDb();
  await ensureIndexes(db);
  const redis = new Redis(config.redisUrl);
  redis.on('error', (error: Error) => {
    console.error('Redis connection error', error);
  });
  await redis.ping();
  registerPigeonWebhook(app, db);
  registerGraderRoutes(app, db, redis);

  // A plain http server, so you can attach WebSockets to it.
  const server = createServer(app);
  server.listen(config.port, () => {
    startOutboundWorker(db);
    console.log(`server on http://localhost:${config.port}`);
  });
}

void start().catch((error: unknown) => {
  console.error('Failed to start server', error);
  process.exitCode = 1;
});

