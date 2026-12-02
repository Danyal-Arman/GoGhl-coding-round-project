import { MongoServerError, type Db } from 'mongodb';
import type { Redis } from 'ioredis';

export type ChangeFrame = Record<string, unknown> & { seq: number; type: string };

const CHANNEL = 'switchboard:realtime:events';

export async function recordChange(
  db: Db,
  redis: Redis,
  workspace: string,
  change: Record<string, unknown> & { type: string },
  sourceEventId?: string,
): Promise<ChangeFrame> {
  const counters = db.collection('realtime_counters');
  let counter;
  try {
    counter = await counters.findOneAndUpdate(
      { workspace },
      { $inc: { seq: 1 }, $setOnInsert: { workspace } },
      { upsert: true, returnDocument: 'after' },
    );
  } catch (error) {
    if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
    counter = await counters.findOneAndUpdate(
      { workspace },
      { $inc: { seq: 1 } },
      { returnDocument: 'after' },
    );
  }
  if (!counter || typeof counter.seq !== 'number') {
    throw new Error(`Failed to allocate realtime sequence for ${workspace}`);
  }

  const frame: ChangeFrame = { ...change, seq: counter.seq };
  await db.collection('realtime_events').insertOne({
    workspace,
    seq: frame.seq,
    frame,
    ...(sourceEventId ? { source_event_id: sourceEventId } : {}),
    created_at: new Date(),
  });
  await redis.publish(CHANNEL, JSON.stringify({ workspace, frame }));
  return frame;
}

export function realtimeChannel(): string {
  return CHANNEL;
}
