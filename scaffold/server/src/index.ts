import express from 'express';
import { createServer } from 'node:http';
import { config } from './config.js';
import { ensureIndexes, getDb } from './db.js';
import { registerPigeonWebhook } from './webhook.js';

const app = express();

app.get('/healthz', (_req, res) => {
  res.json({ ok: true });
});

async function start(): Promise<void> {
  const db = await getDb();
  await ensureIndexes(db);
  registerPigeonWebhook(app, db);

  // A plain http server, so you can attach WebSockets to it.
  const server = createServer(app);
  server.listen(config.port, () => {
    console.log(`server on http://localhost:${config.port}`);
  });
}

void start().catch((error: unknown) => {
  console.error('Failed to start server', error);
  process.exitCode = 1;
});

