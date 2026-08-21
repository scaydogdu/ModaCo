import { randomUUID } from "node:crypto";
import { withTransaction } from "../infra/db.js";
import { markEventProcessed } from "./processed-events.js";

export async function processPromotionBoundary(
  promotionId: string,
  expectedRevision: number,
  eventId?: string
): Promise<void> {
  await withTransaction(async (client) => {
    const promotion = await client.query<{
      product_id: string | null;
      category_id: string | null;
      revision: string;
      status: string;
      ends_at: Date | null;
    }>(
      `SELECT product_id::text, category_id::text, revision::text, status, ends_at
         FROM promotions WHERE id = $1 FOR UPDATE`,
      [promotionId]
    );
    const row = promotion.rows[0];
    if (!row || row.status !== "active" || Number(row.revision) !== expectedRevision || !row.ends_at || row.ends_at > new Date()) {
      if (eventId) await markEventProcessed("promotion-boundary-worker", eventId, client);
      return;
    }
    const epoch = await client.query<{ epoch: string }>(
      `UPDATE pricing_state SET epoch = epoch + 1, updated_at = now()
        WHERE singleton_id RETURNING epoch::text`
    );
    const requestedEpoch = epoch.rows[0]!.epoch;
    const targetType = row.product_id ? "product" : "category";
    const targetId = row.product_id ?? row.category_id!;
    if (targetType === "product") {
      await client.query("UPDATE products SET product_version = product_version + 1 WHERE id = $1", [targetId]);
    } else {
      await client.query("UPDATE categories SET promotion_epoch = promotion_epoch + 1 WHERE id = $1", [targetId]);
    }
    await client.query(
      `UPDATE promotions
          SET revision = revision + 1, projection_requested_epoch = $2, updated_at = now()
        WHERE id = $1`,
      [promotionId, requestedEpoch]
    );
    const recomputeEventId = randomUUID();
    const jobId = randomUUID();
    await client.query(
      `INSERT INTO pricing_recompute_jobs
         (id, event_id, promotion_id, requested_epoch, scope_type, scope_id)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [jobId, recomputeEventId, promotionId, requestedEpoch, targetType, targetId]
    );
    await client.query(
      `INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload)
       VALUES ($1, 'pricing.recompute', 'pricing_recompute_job', $2, $3::jsonb)`,
      [recomputeEventId, jobId, JSON.stringify({ jobId })]
    );
    if (eventId) await markEventProcessed("promotion-boundary-worker", eventId, client);
  });
}
