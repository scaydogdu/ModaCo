import { backgroundQueue } from "../infra/queue.js";
import { pool, withTransaction } from "../infra/db.js";

interface OutboxRow {
  id: string;
  event_type: string;
  payload: Record<string, unknown>;
}

export async function relayOutboxBatch(limit = 100): Promise<number> {
  const events = await withTransaction(async (client) => {
    const result = await client.query<OutboxRow>(
      `SELECT id::text, event_type, payload
         FROM outbox_events
        WHERE published_at IS NULL AND available_at <= now()
        ORDER BY available_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT $1`,
      [limit]
    );
    if (result.rowCount) {
      await client.query(
        `UPDATE outbox_events
            SET attempts = attempts + 1, available_at = now() + interval '30 seconds'
          WHERE id = ANY($1::uuid[])`,
        [result.rows.map((row) => row.id)]
      );
    }
    return result.rows;
  });

  for (const event of events) {
    try {
      await backgroundQueue.add(event.event_type, { eventId: event.id, ...event.payload }, {
        jobId: event.id,
        attempts: 5,
        backoff: { type: "exponential", delay: 1_000 },
        removeOnComplete: 2_000,
        removeOnFail: 5_000
      });
      await pool.query(
        "UPDATE outbox_events SET published_at = now(), last_error = NULL WHERE id = $1",
        [event.id]
      );
    } catch (error) {
      await pool.query(
        "UPDATE outbox_events SET last_error = $2, available_at = now() + interval '10 seconds' WHERE id = $1",
        [event.id, error instanceof Error ? error.message : String(error)]
      );
    }
  }
  return events.length;
}

export async function runOutboxRelay(signal: AbortSignal): Promise<void> {
  while (!signal.aborted) {
    const count = await relayOutboxBatch();
    await new Promise((resolve) => setTimeout(resolve, count ? 25 : 500));
  }
}
