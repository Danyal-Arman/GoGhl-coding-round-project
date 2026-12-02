import { MongoClient, MongoServerError, type Db } from 'mongodb';
import { config } from './config.js';

let client: MongoClient | undefined;

// Connects on first use. Call from anywhere: const db = await getDb();
export async function getDb(): Promise<Db> {
  if (!client) {
    client = new MongoClient(config.mongoUrl);
    await client.connect();
  }
  return client.db();
}

export async function ensureIndexes(db: Db): Promise<void> {
  await Promise.all([
    db.collection('conversations').createIndex(
      { workspace: 1, contact: 1 },
      { unique: true, name: 'workspace_contact_unique' },
    ),
    db.collection('inbound_messages').createIndex(
      { workspace: 1, message_id: 1 },
      { unique: true, name: 'workspace_message_id_unique' },
    ),
    db.collection('inbound_messages').createIndex(
      { workspace: 1, contact: 1, occurred_at: 1, received_at: 1, message_id: 1 },
      { name: 'workspace_contact_inbound_order' },
    ),
    db.collection('webhook_events').createIndex(
      { event_id: 1 },
      { unique: true, name: 'event_id_unique' },
    ),
    db.collection('outbound_messages').createIndex(
      { workspace: 1, client_ref: 1 },
      { unique: true, name: 'workspace_client_ref_unique' },
    ),
    db.collection('outbound_messages').createIndex(
      { client_ref: 1 },
      { unique: true, name: 'client_ref_unique' },
    ),
    db.collection('outbound_messages').createIndex(
      { status: 1, next_attempt_at: 1, lease_until: 1, created_at: 1 },
      { name: 'outbound_queue_ready' },
    ),
    db.collection('sessions').createIndex(
      { expires_at: 1 },
      { expireAfterSeconds: 0, name: 'session_expiry' },
    ),
    db.collection('realtime_counters').createIndex(
      { workspace: 1 },
      { unique: true, name: 'realtime_workspace_counter' },
    ),
    db.collection('realtime_events').createIndex(
      { workspace: 1, seq: 1 },
      { unique: true, name: 'realtime_workspace_sequence' },
    ),
  ]);
}

export async function ensureConversation(db: Db, workspace: string, contact: string): Promise<void> {
  const now = new Date();
  try {
    await db.collection('conversations').updateOne(
      { workspace, contact },
      {
        $set: { updated_at: now },
        $setOnInsert: { workspace, contact, assignee: null, created_at: now },
      },
      { upsert: true },
    );
  } catch (error) {
    if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
    await db.collection('conversations').updateOne(
      { workspace, contact },
      { $set: { updated_at: now } },
    );
  }
}
