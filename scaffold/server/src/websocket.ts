import type { IncomingMessage, Server } from 'node:http';
import { URL } from 'node:url';
import type { Db } from 'mongodb';
import type { Redis } from 'ioredis';
import { WebSocket, WebSocketServer } from 'ws';
import { findSession } from './auth.js';
import type { ChangeFrame } from './realtime.js';
import { realtimeChannel } from './realtime.js';

type Client = {
  socket: WebSocket;
  workspace: string;
  lastSeq: number;
  ready: boolean;
  pending: Map<number, ChangeFrame>;
  flushing: boolean;
};

function isChangeFrame(value: unknown): value is ChangeFrame {
  return (
    typeof value === 'object' &&
    value !== null &&
    'seq' in value &&
    Number.isSafeInteger(value.seq) &&
    typeof value.seq === 'number' &&
    'type' in value &&
    typeof value.type === 'string'
  );
}

function send(client: Client, frame: ChangeFrame): void {
  if (client.socket.readyState === WebSocket.OPEN) {
    client.socket.send(JSON.stringify(frame));
    client.lastSeq = frame.seq;
  }
}

function rejectUpgrade(socket: import('node:stream').Duplex, status: 401 | 403 | 400): void {
  const phrase = status === 401 ? 'Unauthorized' : status === 403 ? 'Forbidden' : 'Bad Request';
  socket.write(`HTTP/1.1 ${status} ${phrase}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

export async function registerWebSocket(server: Server, db: Db, redis: Redis): Promise<void> {
  const subscriber = redis.duplicate();
  subscriber.on('error', (error: Error) => console.error('Realtime Redis subscriber error', error));
  await subscriber.subscribe(realtimeChannel());

  const clients = new Set<Client>();
  const wss = new WebSocketServer({ noServer: true });

  const flush = async (client: Client): Promise<void> => {
    if (client.flushing || !client.ready) return;
    client.flushing = true;
    try {
      while (client.pending.size > 0) {
        const nextSeq = client.lastSeq + 1;
        const frame = client.pending.get(nextSeq);
        if (frame) {
          client.pending.delete(nextSeq);
          send(client, frame);
          continue;
        }
        const higherSeqPending = [...client.pending.keys()].some((seq) => seq > nextSeq);
        if (!higherSeqPending) break;
        const missing = await db.collection('realtime_events').findOne({
          workspace: client.workspace,
          seq: nextSeq,
        });
        if (!missing || !isChangeFrame(missing.frame)) break;
        client.pending.set(missing.frame.seq, missing.frame);
      }
    } finally {
      client.flushing = false;
    }
  };

  subscriber.on('message', (_channel: string, raw: string) => {
    let value: unknown;
    try {
      value = JSON.parse(raw);
    } catch {
      return;
    }
    if (
      typeof value !== 'object' ||
      value === null ||
      !('workspace' in value) ||
      typeof value.workspace !== 'string' ||
      !('frame' in value) ||
      !isChangeFrame(value.frame)
    ) {
      return;
    }
    for (const client of clients) {
      if (client.workspace !== value.workspace || value.frame.seq <= client.lastSeq) continue;
      client.pending.set(value.frame.seq, value.frame);
      void flush(client).catch((error: unknown) => {
        console.error('Failed to deliver realtime event', error);
        client.socket.close(1011, 'Realtime delivery failed');
      });
    }
  });

  server.on('upgrade', (request: IncomingMessage, socket, head) => {
    void (async () => {
      const url = new URL(request.url ?? '/', 'http://localhost');
      if (url.pathname !== '/ws') {
        socket.destroy();
        return;
      }
      const workspace = url.searchParams.get('workspace');
      const afterText = url.searchParams.get('after') ?? '0';
      const after = Number(afterText);
      if (
        !workspace ||
        !/^\d+$/.test(afterText) ||
        !Number.isSafeInteger(after) ||
        after < 0
      ) {
        rejectUpgrade(socket, 400);
        return;
      }

      const session = await findSession(db, request.headers.cookie);
      if (!session) {
        rejectUpgrade(socket, 401);
        return;
      }
      if (!session.workspaces.some((membership) => membership.id === workspace)) {
        rejectUpgrade(socket, 403);
        return;
      }

      wss.handleUpgrade(request, socket, head, (websocket) => {
        const client: Client = {
          socket: websocket,
          workspace,
          lastSeq: after,
          ready: false,
          pending: new Map(),
          flushing: false,
        };
        clients.add(client);
        websocket.on('close', () => clients.delete(client));
        websocket.on('error', (error) => console.error('WebSocket client error', error));
        void db
          .collection('realtime_events')
          .find({ workspace, seq: { $gt: after } })
          .sort({ seq: 1 })
          .toArray()
          .then((events) => {
            for (const event of events) {
              if (!isChangeFrame(event.frame) || event.frame.seq <= client.lastSeq) continue;
              client.pending.set(event.frame.seq, event.frame);
            }
            client.ready = true;
            void flush(client).catch((error: unknown) => {
              console.error('Failed to replay realtime events', error);
              websocket.close(1011, 'Realtime replay failed');
            });
          })
          .catch((error: unknown) => {
            console.error('Failed to load realtime events', error);
            websocket.close(1011, 'Realtime replay failed');
          });
      });
    })().catch((error: unknown) => {
      console.error('WebSocket upgrade failed', error);
      if (!socket.destroyed) rejectUpgrade(socket, 401);
    });
  });
}
