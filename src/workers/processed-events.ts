import type pg from "pg";
import { pool } from "../infra/db.js";

export async function wasEventProcessed(consumerName: string, eventId: string): Promise<boolean> {
  const result = await pool.query(
    `SELECT 1 FROM processed_events
      WHERE consumer_name = $1 AND event_id = $2`,
    [consumerName, eventId]
  );
  return Boolean(result.rowCount);
}

export async function markEventProcessed(
  consumerName: string,
  eventId: string,
  client: pg.Pool | pg.PoolClient = pool
): Promise<void> {
  await client.query(
    `INSERT INTO processed_events (consumer_name, event_id)
     VALUES ($1, $2) ON CONFLICT DO NOTHING`,
    [consumerName, eventId]
  );
}
