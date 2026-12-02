import { randomUUID } from 'node:crypto';
import type { Collection, Db, Document } from 'mongodb';
import type { Redis } from 'ioredis';
import { config } from './config.js';

const LEASE_MS = 10_000;
const LEASE_RENEWAL_MS = 3_000;
const REQUEST_TIMEOUT_MS = 15_000;

const TAKE_RATE_TOKEN = `
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local values = redis.call('HMGET', KEYS[1], 'tokens', 'updated_at')
local tokens = tonumber(values[1])
local updatedAt = tonumber(values[2])
if not tokens or not updatedAt then
  tokens = tonumber(ARGV[1])
  updatedAt = now
else
  tokens = math.min(tonumber(ARGV[1]), tokens + math.max(0, now - updatedAt) * tonumber(ARGV[2]) / 1000)
end
if tokens >= 1 then
  tokens = tokens - 1
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated_at', now)
  redis.call('PEXPIRE', KEYS[1], 10000)
  return 0
end
local wait = math.ceil((1 - tokens) * 1000 / tonumber(ARGV[2]))
redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated_at', now)
redis.call('PEXPIRE', KEYS[1], 10000)
return wait
`;

type OutboundMessage = Document & {
  workspace: string;
  client_ref: string;
  contact: string;
  text: string;
  status: 'queued' | 'sent' | 'delivered' | 'failed';
  attempts: number;
};

function retryDelay(attempts: number): number {
  const maximum = Math.min(30_000, 500 * 2 ** Math.min(Math.max(attempts - 1, 0), 6));
  return Math.ceil(maximum / 2 + Math.random() * maximum / 2);
}

function retryAfterDelay(header: string | null): number | undefined {
  if (!header) return undefined;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return seconds * 1000 + 100 + Math.random() * 200;
  }
  const date = Date.parse(header);
  if (!Number.isFinite(date)) return undefined;
  return Math.max(0, date - Date.now()) + 100 + Math.random() * 200;
}

async function scheduleRetry(
  messages: Collection<OutboundMessage>,
  message: OutboundMessage,
  workerId: string,
  delay: number,
): Promise<void> {
  await messages.updateOne(
    {
      workspace: message.workspace,
      client_ref: message.client_ref,
      status: 'queued',
      lease_owner: workerId,
    },
    {
      $set: { next_attempt_at: new Date(Date.now() + delay) },
      $unset: { lease_owner: '', lease_until: '' },
    },
  );
}

async function sendMessage(
  messages: Collection<OutboundMessage>,
  redis: Redis,
  message: OutboundMessage,
  workerId: string,
): Promise<void> {
  const apiKey = config.pigeon.apiKeys[message.workspace];
  if (!apiKey) {
    await messages.updateOne(
      { workspace: message.workspace, client_ref: message.client_ref, status: 'queued' },
      {
        $set: { status: 'failed', status_updated_at: new Date(), last_error: 'Unknown workspace' },
        $unset: { lease_owner: '', lease_until: '', next_attempt_at: '' },
      },
    );
    return;
  }

  const controller = new AbortController();
  let leaseLost = false;
  const renewLease = async (): Promise<boolean> => {
    try {
      const result = await messages.updateOne(
        {
          workspace: message.workspace,
          client_ref: message.client_ref,
          status: 'queued',
          lease_owner: workerId,
        },
        { $set: { lease_until: new Date(Date.now() + LEASE_MS) } },
      );
      return result.matchedCount === 1;
    } catch (error) {
      console.error('Failed to renew outbound lease', message.client_ref, error);
      return false;
    }
  };
  const heartbeat = setInterval(() => {
    void renewLease().then((renewed) => {
      if (!renewed) {
        leaseLost = true;
        controller.abort();
      }
    });
  }, LEASE_RENEWAL_MS);

  try {
    const wait = Number(
      await redis.eval(
        TAKE_RATE_TOKEN,
        1,
        `switchboard:pigeon:rate:${message.workspace}`,
        8,
        4,
      ),
    );
    if (!Number.isFinite(wait)) throw new Error('Redis returned an invalid rate-limit delay');
    if (wait > 0) {
      await scheduleRetry(messages, message, workerId, wait + 10 + Math.random() * 40);
      return;
    }
    if (leaseLost || !(await renewLease())) return;
    const attempt = message.attempts + 1;
    const attemptResult = await messages.updateOne(
      {
        workspace: message.workspace,
        client_ref: message.client_ref,
        status: 'queued',
        lease_owner: workerId,
      },
      { $inc: { attempts: 1 } },
    );
    if (attemptResult.matchedCount !== 1) return;

    const response = await fetch(`${config.pigeon.url}/v1/messages`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${apiKey}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': message.client_ref,
      },
      body: JSON.stringify({
        to: message.contact,
        text: message.text,
        client_ref: message.client_ref,
      }),
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]),
    });

    if (response.status === 429) {
      const delay = retryAfterDelay(response.headers.get('retry-after')) ?? retryDelay(attempt);
      await scheduleRetry(messages, message, workerId, delay);
      return;
    }

    if (response.status >= 500 || response.status === 408) {
      await scheduleRetry(messages, message, workerId, retryDelay(attempt));
      return;
    }

    if (!response.ok) {
      await messages.updateOne(
        {
          workspace: message.workspace,
          client_ref: message.client_ref,
          status: 'queued',
          lease_owner: workerId,
        },
        {
          $set: {
            status: 'failed',
            status_updated_at: new Date(),
            last_error: `Pigeon responded ${response.status}`,
          },
          $unset: { lease_owner: '', lease_until: '', next_attempt_at: '' },
        },
      );
      return;
    }

    const result: unknown = await response.json();
    const providerMessageId =
      typeof result === 'object' && result !== null && 'id' in result && typeof result.id === 'string'
        ? result.id
        : undefined;
    await messages.updateOne(
      {
        workspace: message.workspace,
        client_ref: message.client_ref,
        status: 'queued',
        lease_owner: workerId,
      },
      {
        $set: {
          status: 'sent',
          sent_at: new Date(),
          ...(providerMessageId ? { provider_message_id: providerMessageId } : {}),
        },
        $unset: { lease_owner: '', lease_until: '', next_attempt_at: '' },
      },
    );
  } catch (error) {
    if (!leaseLost) console.error('Pigeon send failed; scheduling retry', message.client_ref, error);
    await scheduleRetry(messages, message, workerId, retryDelay(message.attempts + 1));
  } finally {
    clearInterval(heartbeat);
  }
}

export function startOutboundWorker(db: Db, redis: Redis): void {
  const messages = db.collection<OutboundMessage>('outbound_messages');
  const workerId = randomUUID();

  const poll = async (): Promise<void> => {
    let delay = 250;
    try {
      const now = new Date();
      const message = await messages.findOneAndUpdate(
        {
          status: 'queued',
          next_attempt_at: { $lte: now },
          $or: [{ lease_until: { $exists: false } }, { lease_until: { $lte: now } }],
        },
        {
          $set: {
            lease_owner: workerId,
            lease_until: new Date(now.getTime() + LEASE_MS),
          },
        },
        { sort: { next_attempt_at: 1, created_at: 1 }, returnDocument: 'after' },
      );

      if (message) {
        delay = 10;
        await sendMessage(messages, redis, message, workerId);
      }
    } catch (error) {
      console.error('Outbound worker failed', error);
      delay = 1000;
    }

    setTimeout(() => {
      void poll();
    }, delay);
  };

  void poll();
}
