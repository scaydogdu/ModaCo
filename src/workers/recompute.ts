import { randomUUID } from "node:crypto";
import type pg from "pg";
import { resolvePrice } from "../domain/resolve.js";
import type { ProductInput } from "../domain/types.js";
import { invalidateProducts } from "../infra/cache.js";
import { pool, withTransaction } from "../infra/db.js";
import { loadRulesForProducts } from "../app/pricing.js";

interface JobRow {
  id: string;
  event_id: string;
  promotion_id: string | null;
  requested_epoch: string;
  scope_type: "product" | "category";
  scope_id: string;
  last_product_id: string;
  status: string;
}

interface ProductRow {
  id: string;
  category_id: string;
  base_price: string;
  source_version: string;
}

export interface ProjectionValue {
  id: string;
  price: string;
  promotionId: string | null;
  sourceVersion: string;
}

export async function applyProjectionValues(
  client: pg.PoolClient,
  values: readonly ProjectionValue[],
  requestedEpoch: string
): Promise<string[]> {
  if (!values.length) return [];
  const updated = await client.query<{ id: string }>(
    `UPDATE products p
        SET effective_price = v.price,
            applied_promotion_id = v.promotion_id,
            pricing_epoch = $2::bigint,
            updated_at = now()
       FROM jsonb_to_recordset($1::jsonb)
            AS v(id bigint, price bigint, promotion_id bigint, source_version bigint)
      WHERE p.id = v.id
        AND p.pricing_epoch <= $2::bigint
        AND p.source_version = v.source_version
      RETURNING p.id::text`,
    [JSON.stringify(values.map((value) => ({
      id: value.id,
      price: value.price,
      promotion_id: value.promotionId,
      source_version: value.sourceVersion
    }))), requestedEpoch]
  );
  return updated.rows.map((row) => row.id);
}

async function claimJob(client: pg.PoolClient, id: string, leaseToken: string): Promise<JobRow | null> {
  const result = await client.query<JobRow>(
    `UPDATE pricing_recompute_jobs
        SET status = 'running', lease_token = $2,
            lease_expires_at = now() + interval '5 minutes', updated_at = now(), last_error = NULL
      WHERE id = $1
        AND (status IN ('pending', 'failed')
          OR (status = 'running' AND lease_expires_at < now()))
        AND NOT EXISTS (
          SELECT 1 FROM processed_events pe
           WHERE pe.consumer_name = 'pricing-worker'
             AND pe.event_id = pricing_recompute_jobs.event_id
        )
      RETURNING id::text, event_id::text, promotion_id::text, requested_epoch::text,
                scope_type, scope_id::text, last_product_id::text, status`,
    [id, leaseToken]
  );
  return result.rows[0] ?? null;
}

export async function recomputeProjection(jobId: string): Promise<void> {
  const leaseToken = randomUUID();
  const initial = await withTransaction((client) => claimJob(client, jobId, leaseToken));
  if (!initial) return;
  let lastId = initial.last_product_id;

  try {
    while (true) {
      const batch = await withTransaction(async (client) => {
        const current = await client.query<JobRow>(
          `SELECT id::text, event_id::text, promotion_id::text, requested_epoch::text,
                  scope_type, scope_id::text, last_product_id::text, status
             FROM pricing_recompute_jobs
            WHERE id = $1 AND lease_token = $2 AND lease_expires_at > now()
            FOR UPDATE`,
          [jobId, leaseToken]
        );
        const job = current.rows[0];
        if (!job || job.status === "completed") return { done: true, updatedIds: [] as string[] };
        const products = await client.query<ProductRow>(
          `SELECT p.id::text, p.category_id::text, p.base_price::text, p.source_version::text
             FROM products p
            WHERE p.id > $1
              AND (($2 = 'product' AND p.id = $3::bigint)
                OR ($2 = 'category' AND p.category_id = $3::bigint))
            ORDER BY p.id
            FOR UPDATE
            LIMIT 1000`,
          [lastId, job.scope_type, job.scope_id]
        );
        if (!products.rowCount) return { done: true, updatedIds: [] as string[] };
        const inputs: ProductInput[] = products.rows.map((row) => ({
          id: row.id,
          categoryId: row.category_id,
          basePrice: BigInt(row.base_price)
        }));
        const now = new Date();
        const rules = await loadRulesForProducts(client, inputs, now);
        const values = products.rows.map((row) => {
          const resolved = resolvePrice({
            id: row.id,
            categoryId: row.category_id,
            basePrice: BigInt(row.base_price)
          }, rules, now);
          return {
            id: row.id,
            price: resolved.effectivePrice.toString(),
            promotionId: resolved.promotionId,
            sourceVersion: row.source_version
          };
        });
        const updatedIds = await applyProjectionValues(client, values, job.requested_epoch);
        lastId = products.rows.at(-1)!.id;
        await client.query(
          `UPDATE pricing_recompute_jobs
              SET last_product_id = $3, processed_rows = processed_rows + $4,
                  lease_expires_at = now() + interval '5 minutes', updated_at = now()
            WHERE id = $1 AND lease_token = $2`,
          [jobId, leaseToken, lastId, products.rowCount]
        );
        return { done: false, updatedIds };
      }, "REPEATABLE READ");
      if (batch.updatedIds.length) {
        await invalidateProducts(batch.updatedIds);
      }
      if (batch.done) break;
    }

    await withTransaction(async (client) => {
      const job = await client.query<JobRow>(
        `UPDATE pricing_recompute_jobs
            SET status = 'completed', completed_at = now(), updated_at = now(), last_error = NULL,
                lease_token = NULL, lease_expires_at = NULL
          WHERE id = $1 AND lease_token = $2 AND status = 'running'
          RETURNING id::text, event_id::text, promotion_id::text, requested_epoch::text,
                    scope_type, scope_id::text, last_product_id::text, status`,
        [jobId, leaseToken]
      );
      const row = job.rows[0];
      if (!row) return;
      if (row.promotion_id) {
        const outstanding = await client.query(
          `SELECT 1 FROM pricing_recompute_jobs
            WHERE promotion_id = $1 AND requested_epoch = $2 AND status <> 'completed' LIMIT 1`,
          [row.promotion_id, row.requested_epoch]
        );
        if (!outstanding.rowCount) {
          await client.query(
            `UPDATE promotions
                SET projection_ready_epoch = GREATEST(COALESCE(projection_ready_epoch, 0), $2::bigint)
              WHERE id = $1 AND projection_requested_epoch >= $2`,
            [row.promotion_id, row.requested_epoch]
          );
        }
      }
      await client.query(
        `INSERT INTO processed_events (consumer_name, event_id)
         VALUES ('pricing-worker', $1) ON CONFLICT DO NOTHING`,
        [row.event_id]
      );
    });
  } catch (error) {
    await pool.query(
      `UPDATE pricing_recompute_jobs
          SET status = 'failed', last_error = $3, updated_at = now(),
              lease_token = NULL, lease_expires_at = NULL
        WHERE id = $1 AND lease_token = $2`,
      [jobId, leaseToken, error instanceof Error ? error.message : String(error)]
    );
    throw error;
  }
}
