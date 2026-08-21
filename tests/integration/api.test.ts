import request from "supertest";
import { unlink, writeFile } from "node:fs/promises";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createApp } from "../../src/api/app.js";
import { createIngestJob, getIngestJob } from "../../src/app/ingest.js";
import { createPromotion } from "../../src/app/promotions.js";
import { pool } from "../../src/infra/db.js";
import { processIngestChunk, splitIngestJob } from "../../src/workers/ingest.js";
import { recomputeProjection } from "../../src/workers/recompute.js";

vi.mock("../../src/infra/cache.js", () => ({
  getCachedProduct: vi.fn(async () => null),
  setCachedProduct: vi.fn(async () => undefined),
  invalidateProducts: vi.fn(async () => undefined),
  closeRedis: vi.fn(async () => undefined)
}));

const run = process.env.RUN_INTEGRATION === "1" ? describe : describe.skip;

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
    expect(detail.body.product.effectivePrice).toBe("5000");

    await recomputeProjection(promotion.body.recomputeJobId);
    const status = await request(app).get(`/promotions/${promotion.body.id}`);
    expect(status.body.projectionStatus).toBe("ready");
    const listing = await request(app).get("/products?category=accessories&sort=effective_price:asc");
    expect(listing.body.data[0].effectivePrice).toBe("5000");
  });

  it("rejects cursor tampering", async () => {
    const page = await request(createApp()).get("/products?limit=1");
    if (!page.body.nextCursor) return;
    const response = await request(createApp()).get(`/products?limit=1&cursor=${page.body.nextCursor}x`);
    expect(response.status).toBe(422);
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
    await writeFile(file, "sku,name,category_slug,base_price,stock\nI-1,\"Blue\nBag\",bags,1250,4\nI-2,Hat,hats,900,2\n");
    try {
      const job = await createIngestJob({
        objectKey, vendorSequence: 99n, vendorUpdatedAt: new Date("2026-08-21T00:00:00Z")
      });
      await splitIngestJob(job.id);
      const chunks = await pool.query<{ chunk_no: number }>(
        "SELECT chunk_no FROM ingest_chunks WHERE job_id = $1 ORDER BY chunk_no",
        [job.id]
      );
      for (const chunk of chunks.rows) await processIngestChunk(job.id, chunk.chunk_no);
      const complete = await getIngestJob(job.id);
      expect(complete.status).toBe("completed");
      expect(complete.rowsOk).toBe("2");
    } finally {
      await unlink(file).catch(() => undefined);
    }
  });
});
