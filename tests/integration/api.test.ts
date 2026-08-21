import request from "supertest";
import { createHash, randomUUID } from "node:crypto";
import { unlink, writeFile } from "node:fs/promises";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createApp } from "../../src/api/app.js";
import { createIngestJob, getIngestJob } from "../../src/app/ingest.js";
import { createPromotion } from "../../src/app/promotions.js";
import { pool, withTransaction } from "../../src/infra/db.js";
import { processIngestChunk, splitIngestJob } from "../../src/workers/ingest.js";
import { applyProjectionValues, recomputeProjection } from "../../src/workers/recompute.js";

vi.mock("../../src/infra/cache.js", () => ({
  getCachedProduct: vi.fn(async () => null),
  setCachedProduct: vi.fn(async () => undefined),
  invalidateProducts: vi.fn(async () => undefined),
  closeRedis: vi.fn(async () => undefined)
}));

const run = process.env.RUN_INTEGRATION === "1" ? describe : describe.skip;
const digest = (value: string) => createHash("sha256").update(value).digest("hex");

run("API and projection integration", () => {
  beforeAll(async () => {
    await pool.query(
      `TRUNCATE processed_events, outbox_events, pricing_recompute_jobs, ingest_chunks,
                products, promotions, ingest_jobs, categories RESTART IDENTITY CASCADE`
    );
    await pool.query("UPDATE pricing_state SET epoch = 0, updated_at = now() WHERE singleton_id");
    await pool.query("INSERT INTO categories (slug, name) VALUES ('accessories', 'Accessories')");
  });

  afterAll(async () => {
    await pool.end();
  });

  it("applies a live category sale immediately on detail and converges the list projection", async () => {
    const app = createApp();
    const product = await request(app).post("/products").send({
      sku: "TEST-1", name: "Bag", categoryId: "1", basePrice: "10000", stock: 5
    });
    expect(product.status).toBe(201);

    const promotion = await request(app).post("/promotions").send({
      name: "Flash", discountType: "percentage", value: "5000",
      startsAt: new Date(Date.now() - 1_000).toISOString(), categoryId: "1"
    });
    expect(promotion.status).toBe(202);

    const detail = await request(app).get(`/products/${product.body.id}`);
    expect(detail.body.effectivePrice).toBe("5000");

    await recomputeProjection(promotion.body.recomputeJobId);
    const status = await request(app).get(`/promotions/${promotion.body.id}`);
    expect(status.body.projectionStatus).toBe("ready");
    const listing = await request(app).get("/products?category=accessories&sort=effective_price:asc");
    expect(listing.body.data[0].effectivePrice).toBe("5000");

    const before = await pool.query<{ processed_rows: number }>(
      "SELECT processed_rows FROM pricing_recompute_jobs WHERE id = $1",
      [promotion.body.recomputeJobId]
    );
    await recomputeProjection(promotion.body.recomputeJobId);
    const after = await pool.query<{ processed_rows: number }>(
      "SELECT processed_rows FROM pricing_recompute_jobs WHERE id = $1",
      [promotion.body.recomputeJobId]
    );
    expect(after.rows[0]!.processed_rows).toBe(before.rows[0]!.processed_rows);
    const processed = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM processed_events pe
        JOIN pricing_recompute_jobs j ON j.event_id = pe.event_id
       WHERE j.id = $1 AND pe.consumer_name = 'pricing-worker'`,
      [promotion.body.recomputeJobId]
    );
    expect(processed.rows[0]!.count).toBe("1");
  });

  it("rejects cursor tampering", async () => {
    await request(createApp()).post("/products").send({
      sku: "TEST-2", name: "Scarf", categoryId: "1", basePrice: "12000", stock: 2
    });
    const page = await request(createApp()).get("/products?limit=1");
    expect(page.body.nextCursor).toBeTruthy();
    const response = await request(createApp()).get(`/products?limit=1&cursor=${page.body.nextCursor}x`);
    expect(response.status).toBe(422);
  });

  it("does not expose database error messages on 500 responses", async () => {
    const response = await request(createApp()).get(`/products/${"9".repeat(40)}`);
    expect(response.status).toBe(500);
    expect(response.body).toEqual({ error: "internal_server_error" });
  });

  it("rejects stale pricing epochs and source versions in the projection SQL", async () => {
    const category = await pool.query<{ id: string }>(
      "INSERT INTO categories (slug, name) VALUES ('guarded', 'Guarded') RETURNING id::text"
    );
    const product = await pool.query<{ id: string }>(
      `INSERT INTO products
         (sku, name, category_id, base_price, stock, effective_price,
          pricing_epoch, product_version, source_version)
       VALUES ('GUARDED-1', 'Guarded', $1, 1000, 1, 700, 20, 1, 5)
       RETURNING id::text`,
      [category.rows[0]!.id]
    );
    const id = product.rows[0]!.id;
    const staleEpoch = await withTransaction((client) => applyProjectionValues(client, [{
      id, price: "900", promotionId: null, sourceVersion: "5"
    }], "10"));
    const staleSource = await withTransaction((client) => applyProjectionValues(client, [{
      id, price: "800", promotionId: null, sourceVersion: "4"
    }], "21"));
    expect(staleEpoch).toEqual([]);
    expect(staleSource).toEqual([]);
    const unchanged = await pool.query<{ effective_price: string; pricing_epoch: string }>(
      "SELECT effective_price::text, pricing_epoch::text FROM products WHERE id = $1",
      [id]
    );
    expect(unchanged.rows[0]).toEqual({ effective_price: "700", pricing_epoch: "20" });
  });

  it("consults processed_events before a pending recompute", async () => {
    const category = await pool.query<{ id: string }>(
      "INSERT INTO categories (slug, name) VALUES ('dedupe', 'Dedupe') RETURNING id::text"
    );
    const promotion = await createPromotion({
      name: "Already processed", discountType: "percentage", value: 1_000n,
      startsAt: new Date(Date.now() - 1_000), endsAt: null, categoryId: category.rows[0]!.id
    });
    const job = await pool.query<{ event_id: string }>(
      "SELECT event_id::text FROM pricing_recompute_jobs WHERE id = $1",
      [promotion.recomputeJobId]
    );
    await pool.query(
      "INSERT INTO processed_events (consumer_name, event_id) VALUES ('pricing-worker', $1)",
      [job.rows[0]!.event_id]
    );
    await recomputeProjection(promotion.recomputeJobId);
    const state = await pool.query<{ status: string }>(
      "SELECT status FROM pricing_recompute_jobs WHERE id = $1",
      [promotion.recomputeJobId]
    );
    expect(state.rows[0]!.status).toBe("pending");
  });

  it("keyset recompute visits numeric IDs that sort differently as text", async () => {
    const category = await pool.query<{ id: string }>(
      "INSERT INTO categories (slug, name) VALUES ('bulk', 'Bulk') RETURNING id::text"
    );
    await pool.query(
      `INSERT INTO products
         (sku, name, category_id, base_price, stock, effective_price, product_version, source_version)
       SELECT 'BULK-' || n, 'Bulk ' || n, $1, 1000, 1, 1000, 1, 1
         FROM generate_series(1, 10005) n`,
      [category.rows[0]!.id]
    );
    const promotion = await createPromotion({
      name: "Bulk 50%", discountType: "percentage", value: 5_000n,
      startsAt: new Date(Date.now() - 1_000), endsAt: null, categoryId: category.rows[0]!.id
    });
    await recomputeProjection(promotion.recomputeJobId);
    const count = await pool.query<{ count: string }>(
      "SELECT count(*)::text AS count FROM products WHERE category_id = $1 AND applied_promotion_id = $2",
      [category.rows[0]!.id, promotion.id]
    );
    expect(count.rows[0]!.count).toBe("10005");
  });

  it("ingests a quoted-newline CSV through durable chunks", async () => {
    const objectKey = `integration-${Date.now()}.csv`;
    const file = `storage/uploads/${objectKey}`;
    const content = "sku,name,category_slug,base_price,stock\nI-1,\"Blue\nBag\",bags,1250,4\nBAD,Bad,bags,not-money,2\nI-2,Hat,hats,900,2\n";
    await writeFile(file, content);
    try {
      const job = await createIngestJob({
        objectKey, sha256: digest(content), vendorSequence: 99n,
        vendorUpdatedAt: new Date("2026-08-21T00:00:00Z")
      });
      await splitIngestJob(job.id);
      const chunks = await pool.query<{ chunk_no: number }>(
        "SELECT chunk_no FROM ingest_chunks WHERE job_id = $1 ORDER BY chunk_no",
        [job.id]
      );
      const staleToken = randomUUID();
      await pool.query(
        `UPDATE ingest_chunks SET status = 'processing', lease_token = $3,
                lease_expires_at = now() - interval '1 second'
          WHERE job_id = $1 AND chunk_no = $2`,
        [job.id, chunks.rows[0]!.chunk_no, staleToken]
      );
      for (const chunk of chunks.rows) await processIngestChunk(job.id, chunk.chunk_no);
      const complete = await getIngestJob(job.id);
      expect(complete.status).toBe("completed");
      expect(complete.rowsOk).toBe("2");
      expect(complete.rowsFailed).toBe("1");
      const staleCommit = await pool.query(
        `UPDATE ingest_chunks SET status = 'done'
          WHERE job_id = $1 AND chunk_no = $2 AND lease_token = $3`,
        [job.id, chunks.rows[0]!.chunk_no, staleToken]
      );
      expect(staleCommit.rowCount).toBe(0);
    } finally {
      await unlink(file).catch(() => undefined);
    }
  });

  it("refreshes pricing after parsing when a promotion commits mid-ingest", async () => {
    const objectKey = `race-${Date.now()}.csv`;
    const file = `storage/uploads/${objectKey}`;
    const content = "sku,name,category_slug,base_price,stock\nRACE-1,Race,race,1000,1\n";
    await pool.query("INSERT INTO categories (slug, name) VALUES ('race', 'Race') ON CONFLICT DO NOTHING");
    await writeFile(file, content);
    try {
      const job = await createIngestJob({
        objectKey, sha256: digest(content), vendorSequence: 100n,
        vendorUpdatedAt: new Date("2026-08-21T00:00:00Z")
      });
      await splitIngestJob(job.id);
      const chunk = await pool.query<{ chunk_no: number }>(
        "SELECT chunk_no FROM ingest_chunks WHERE job_id = $1",
        [job.id]
      );
      await processIngestChunk(job.id, chunk.rows[0]!.chunk_no, undefined, {
        beforeMerge: async () => {
          const category = await pool.query<{ id: string }>(
            "SELECT id::text FROM categories WHERE slug = 'race'"
          );
          await createPromotion({
            name: "Race sale", discountType: "percentage", value: 5_000n,
            startsAt: new Date(Date.now() - 1_000), endsAt: null,
            categoryId: category.rows[0]!.id
          });
        }
      });
      const product = await pool.query<{ effective_price: string; pricing_epoch: string }>(
        "SELECT effective_price::text, pricing_epoch::text FROM products WHERE sku = 'RACE-1'"
      );
      expect(product.rows[0]!.effective_price).toBe("500");
      expect(BigInt(product.rows[0]!.pricing_epoch)).toBeGreaterThan(0n);
    } finally {
      await unlink(file).catch(() => undefined);
    }
  });

  it("does not let an older ingest pricing snapshot overwrite a newer projection epoch", async () => {
    const objectKey = `ingest-fence-${Date.now()}.csv`;
    const file = `storage/uploads/${objectKey}`;
    const content = "sku,name,category_slug,base_price,stock\nINGEST-GUARD,Incoming,ingest-guard,2000,3\n";
    const category = await pool.query<{ id: string }>(
      "INSERT INTO categories (slug, name) VALUES ('ingest-guard', 'Ingest Guard') RETURNING id::text"
    );
    await pool.query(
      `INSERT INTO products
         (sku, name, category_id, base_price, stock, effective_price,
          pricing_epoch, product_version, source_version)
       VALUES ('INGEST-GUARD', 'Existing', $1, 1000, 1, 400, 999, 1, 1)`,
      [category.rows[0]!.id]
    );
    await writeFile(file, content);
    try {
      const job = await createIngestJob({
        objectKey, sha256: digest(content), vendorSequence: 102n,
        vendorUpdatedAt: new Date("2026-08-21T00:00:00Z")
      });
      await splitIngestJob(job.id);
      const chunk = await pool.query<{ chunk_no: number }>(
        "SELECT chunk_no FROM ingest_chunks WHERE job_id = $1",
        [job.id]
      );
      await processIngestChunk(job.id, chunk.rows[0]!.chunk_no);
      const product = await pool.query<{
        name: string;
        base_price: string;
        effective_price: string;
        pricing_epoch: string;
      }>(
        `SELECT name, base_price::text, effective_price::text, pricing_epoch::text
           FROM products WHERE sku = 'INGEST-GUARD'`
      );
      expect(product.rows[0]).toEqual({
        name: "Existing", base_price: "1000", effective_price: "400", pricing_epoch: "999"
      });
    } finally {
      await unlink(file).catch(() => undefined);
    }
  });

  it("dead-letters a structurally invalid chunk after bounded attempts without duplicating its job", async () => {
    const objectKey = `dead-${Date.now()}.csv`;
    const file = `storage/uploads/${objectKey}`;
    const content = "sku,name,category_slug,base_price,stock\nD-1,\"unterminated,bags,1000,1";
    await writeFile(file, content);
    try {
      const input = {
        objectKey, sha256: digest(content), vendorSequence: 101n,
        vendorUpdatedAt: new Date("2026-08-21T00:00:00Z")
      };
      const job = await createIngestJob(input);
      await splitIngestJob(job.id);
      const chunk = await pool.query<{ chunk_no: number }>(
        "SELECT chunk_no FROM ingest_chunks WHERE job_id = $1",
        [job.id]
      );
      for (let attempt = 0; attempt < 3; attempt += 1) {
        await expect(processIngestChunk(job.id, chunk.rows[0]!.chunk_no)).rejects.toThrow();
      }
      const failed = await getIngestJob(job.id);
      expect(failed.status).toBe("failed");
      expect(failed.chunks.dead_letter).toBe("1");
      const duplicate = await createIngestJob(input);
      expect(duplicate.id).toBe(job.id);
    } finally {
      await unlink(file).catch(() => undefined);
    }
  });
});
