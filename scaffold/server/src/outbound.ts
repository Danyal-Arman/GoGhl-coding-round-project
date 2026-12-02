import { randomUUID } from 'node:crypto';
import type { Collection, Db, Document } from 'mongodb';
import { config } from './config.js';

type OutboundMessage = Document & {
  workspace: string;
  client_ref: string;
  contact: string;
  text: string;
  status: 'queued' | 'sent' | 'delivered' | 'failed';
  attempts: number;
};

function retryDelay(attempts: number): number {
  return Math.min(30_000, 500 * 2 ** Math.min(Math.max(attempts - 1, 0), 6));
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

  try {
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
      signal: AbortSignal.timeout(15_000),
    });

    if (response.status === 429) {
      const retryAfter = Number(response.headers.get('retry-after'));
      const delay = Number.isFinite(retryAfter) && retryAfter >= 0
        ? Math.max(1, retryAfter) * 1000 + 100
        : retryDelay(message.attempts);
      await scheduleRetry(messages, message, workerId, delay);
      return;
    }

    if (response.status >= 500 || response.status === 408) {
      await scheduleRetry(messages, message, workerId, retryDelay(message.attempts));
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
    console.error('Pigeon send failed; scheduling retry', message.client_ref, error);
    await scheduleRetry(messages, message, workerId, retryDelay(message.attempts));
  }
}

export function startOutboundWorker(db: Db): void {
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
            lease_until: new Date(now.getTime() + 30_000),
          },
          $inc: { attempts: 1 },
        },
        { sort: { next_attempt_at: 1, created_at: 1 }, returnDocument: 'after' },
      );

      if (message) {
        delay = 10;
        await sendMessage(messages, message, workerId);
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
