import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { db, pool, withTransaction } from "../infra/db.js";
import { promotionsTable } from "../infra/schema.js";

export interface PromotionInput {
  name: string;
  discountType: "percentage" | "fixed";
  value: bigint;
  startsAt: Date;
  endsAt: Date | null;
  productId?: string | undefined;
  categoryId?: string | undefined;
}

interface Target {
  type: "product" | "category";
  id: string;
}

function targetFrom(input: { productId?: string | undefined; categoryId?: string | undefined }): Target {
  if (Boolean(input.productId) === Boolean(input.categoryId)) {
    throw Object.assign(new Error("exactly one productId or categoryId is required"), { status: 422 });
  }
  return input.productId
    ? { type: "product", id: input.productId }
    : { type: "category", id: input.categoryId! };
}

async function lockAndBumpTarget(client: import("pg").PoolClient, target: Target): Promise<void> {
  if (target.type === "category") {
    const result = await client.query(
      "UPDATE categories SET promotion_epoch = promotion_epoch + 1 WHERE id = $1 RETURNING id",
      [target.id]
    );
    if (!result.rowCount) throw Object.assign(new Error("category not found"), { status: 404 });
  } else {
    const result = await client.query(
      "UPDATE products SET product_version = product_version + 1, updated_at = now() WHERE id = $1 RETURNING id",
      [target.id]
    );
    if (!result.rowCount) throw Object.assign(new Error("product not found"), { status: 404 });
  }
}

async function allocateEpoch(client: import("pg").PoolClient): Promise<string> {
  const result = await client.query<{ epoch: string }>(
    `UPDATE pricing_state SET epoch = epoch + 1, updated_at = now()
      WHERE singleton_id RETURNING epoch::text`
  );
  return result.rows[0]!.epoch;
}

async function enqueueRecompute(
  client: import("pg").PoolClient,
  promotionId: string,
  target: Target,
  epoch: string,
  availableAt = new Date()
): Promise<string> {
  const jobId = randomUUID();
  const eventId = randomUUID();
  await client.query(
    `INSERT INTO pricing_recompute_jobs
       (id, event_id, promotion_id, requested_epoch, scope_type, scope_id)
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [jobId, eventId, promotionId, epoch, target.type, target.id]
  );
  await client.query(
    `INSERT INTO outbox_events
       (id, event_type, aggregate_type, aggregate_id, payload, available_at)
     VALUES ($1, 'pricing.recompute', 'pricing_recompute_job', $2, $3::jsonb, $4)`,
    [eventId, jobId, JSON.stringify({ jobId }), availableAt]
  );
  return jobId;
}

export async function createPromotion(input: PromotionInput) {
  const target = targetFrom(input);
  return withTransaction(async (client) => {
    const epoch = await allocateEpoch(client);
    await lockAndBumpTarget(client, target);
    const result = await client.query<{ id: string; created_at: Date }>(
      `INSERT INTO promotions
         (name, product_id, category_id, discount_type, value, starts_at, ends_at,
          projection_requested_epoch)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       RETURNING id::text, created_at`,
      [input.name, target.type === "product" ? target.id : null,
        target.type === "category" ? target.id : null, input.discountType,
        input.value.toString(), input.startsAt, input.endsAt, epoch]
    );
    const promotion = result.rows[0]!;
    const jobId = await enqueueRecompute(
      client,
      promotion.id,
      target,
      epoch,
      input.startsAt > new Date() ? input.startsAt : new Date()
    );
    if (input.endsAt) {
      await client.query(
        `INSERT INTO outbox_events
           (event_type, aggregate_type, aggregate_id, payload, available_at)
         VALUES ('promotion.boundary', 'promotion', $1, $2::jsonb, $3)`,
        [promotion.id, JSON.stringify({ promotionId: promotion.id, expectedRevision: 1 }), input.endsAt]
      );
    }
    return {
      id: promotion.id,
      ...input,
      target,
      requestedEpoch: epoch,
      readyEpoch: null,
      projectionStatus: "pending",
      recomputeJobId: jobId
    };
  });
}

async function loadTarget(id: string): Promise<{
  target: Target;
  revision: string;
  status: string;
  startsAt: Date;
  endsAt: Date | null;
}> {
  const result = await pool.query<{
    product_id: string | null;
    category_id: string | null;
    revision: string;
    status: string;
    starts_at: Date;
    ends_at: Date | null;
  }>(
    `SELECT product_id::text, category_id::text, revision::text, status, starts_at, ends_at
       FROM promotions WHERE id = $1`,
    [id]
  );
  const row = result.rows[0];
  if (!row) throw Object.assign(new Error("promotion not found"), { status: 404 });
  return {
    target: row.product_id
      ? { type: "product", id: row.product_id }
      : { type: "category", id: row.category_id! },
    revision: row.revision,
    status: row.status,
    startsAt: row.starts_at,
    endsAt: row.ends_at
  };
}

export async function cancelPromotion(id: string) {
  const snapshot = await loadTarget(id);
  if (snapshot.status === "cancelled") return { id, status: "cancelled", idempotent: true };
  return withTransaction(async (client) => {
    const epoch = await allocateEpoch(client);
    await lockAndBumpTarget(client, snapshot.target);
    const updated = await client.query(
      `UPDATE promotions
          SET status = 'cancelled', revision = revision + 1,
              projection_requested_epoch = $2, updated_at = now()
        WHERE id = $1 AND revision = $3 AND status = 'active'
        RETURNING id`,
      [id, epoch, snapshot.revision]
    );
    if (!updated.rowCount) throw Object.assign(new Error("promotion changed concurrently"), { status: 409 });
    const jobId = await enqueueRecompute(client, id, snapshot.target, epoch);
    return { id, status: "cancelled", requestedEpoch: epoch, recomputeJobId: jobId };
  });
}

export async function assignPromotion(id: string, targetInput: { productId?: string | undefined; categoryId?: string | undefined }) {
  const next = targetFrom(targetInput);
  const snapshot = await loadTarget(id);
  if (snapshot.target.type === next.type && snapshot.target.id === next.id) {
    return { id, target: next, idempotent: true };
  }
  return withTransaction(async (client) => {
    const epoch = await allocateEpoch(client);
    const targets = [snapshot.target, next].sort((a, b) =>
      a.type === b.type ? BigInt(a.id) < BigInt(b.id) ? -1 : 1 : a.type === "category" ? -1 : 1
    );
    for (const target of targets) await lockAndBumpTarget(client, target);
    const updated = await client.query(
      `UPDATE promotions
          SET product_id = $2, category_id = $3, revision = revision + 1,
              projection_requested_epoch = $4, updated_at = now()
        WHERE id = $1 AND revision = $5 AND status = 'active'
        RETURNING id`,
      [id, next.type === "product" ? next.id : null,
        next.type === "category" ? next.id : null, epoch, snapshot.revision]
    );
    if (!updated.rowCount) throw Object.assign(new Error("promotion changed concurrently"), { status: 409 });
    const oldJobId = await enqueueRecompute(client, id, snapshot.target, epoch);
    const newJobId = await enqueueRecompute(
      client,
      id,
      next,
      epoch,
      snapshot.startsAt > new Date() ? snapshot.startsAt : new Date()
    );
    if (snapshot.endsAt) {
      await client.query(
        `INSERT INTO outbox_events
           (event_type, aggregate_type, aggregate_id, payload, available_at)
         VALUES ('promotion.boundary', 'promotion', $1, $2::jsonb, $3)`,
        [id, JSON.stringify({ promotionId: id, expectedRevision: Number(snapshot.revision) + 1 }), snapshot.endsAt]
      );
    }
    return { id, target: next, requestedEpoch: epoch, recomputeJobIds: [oldJobId, newJobId] };
  });
}

export async function getPromotion(id: string) {
  const [record] = await db.select().from(promotionsTable)
    .where(eq(promotionsTable.id, BigInt(id))).limit(1);
  const row = record ? {
    id: record.id.toString(),
    name: record.name,
    productId: record.productId?.toString() ?? null,
    categoryId: record.categoryId?.toString() ?? null,
    discountType: record.discountType,
    value: record.value.toString(),
    startsAt: record.startsAt,
    endsAt: record.endsAt,
    status: record.status,
    revision: record.revision.toString(),
    requestedEpoch: record.requestedEpoch.toString(),
    readyEpoch: record.readyEpoch?.toString() ?? null
  } : null;
  if (!row) throw Object.assign(new Error("promotion not found"), { status: 404 });
  return {
    ...row,
    projectionStatus: row.readyEpoch && BigInt(row.readyEpoch) >= BigInt(row.requestedEpoch)
      ? "ready"
      : "pending"
  };
}
