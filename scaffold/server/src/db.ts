import { MongoClient, type Db } from 'mongodb';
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
    db.collection('inbound_messages').createIndex(
      { workspace: 1, message_id: 1 },
      { unique: true, name: 'workspace_message_id_unique' },
    ),
    db.collection('webhook_events').createIndex(
      { event_id: 1 },
      { unique: true, name: 'event_id_unique' },
    ),
    db.collection('outbound_messages').createIndex(
      { workspace: 1, client_ref: 1 },
      { unique: true, name: 'workspace_client_ref_unique' },
    ),
  ]);
}
