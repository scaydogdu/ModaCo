import { open } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { parse } from "csv-parse/sync";
import { config } from "../config.js";
import { resolvePrice } from "../domain/resolve.js";
import type { ProductInput } from "../domain/types.js";
import { invalidateProducts } from "../infra/cache.js";
import { pool, withTransaction } from "../infra/db.js";
import { splitCsvRanges } from "../ingest/csv-boundaries.js";
import { resolveObjectPath } from "../app/ingest.js";
import { loadRulesForProducts } from "../app/pricing.js";

interface IngestJob {
  id: string;
  object_key: string;
  blob_sha256: string;
  blob_size_bytes: string;
  vendor_sequence: string;
  vendor_updated_at: Date;
  next_byte_offset: string;
  next_chunk_no: number;
  splitting_complete: boolean;
}

interface CsvRecord {
  sku: string;
  name: string;
  category_slug: string;
  base_price: string;
  stock: string;
}

interface NormalizedRecord {
  sku: string;
  name: string;
  categorySlug: string;
  basePrice: bigint;
  stock: number;
  ordinal: bigint;
}

async function readRange(filePath: string, start: number, end: number): Promise<string> {
  const handle = await open(filePath, "r");
  try {
    const buffer = Buffer.alloc(end - start);
    await handle.read(buffer, 0, buffer.length, start);
    return buffer.toString("utf8");
  } finally {
    await handle.close();
  }
}

function normalizeRows(text: string, chunkNo: number): NormalizedRecord[] {
  const records = parse(text, {
    columns: ["sku", "name", "category_slug", "base_price", "stock"],
    bom: true,
    skip_empty_lines: true,
    relax_column_count: false
  }) as CsvRecord[];
  const latest = new Map<string, NormalizedRecord>();
  for (let index = 0; index < records.length; index += 1) {
    const row = records[index]!;
    if (!row.sku || !row.name || !row.category_slug || !/^\d+$/.test(row.base_price) || !/^\d+$/.test(row.stock)) {
      throw new Error(`invalid vendor row ${index + 1} in chunk ${chunkNo}`);
    }
    const price = BigInt(row.base_price);
    const stock = Number(row.stock);
    if (price > 900_000_000_000_000n || !Number.isSafeInteger(stock)) {
      throw new Error(`vendor row ${index + 1} exceeds numeric limits`);
    }
    latest.set(row.sku, {
      sku: row.sku,
      name: row.name,
      categorySlug: row.category_slug,
      basePrice: price,
      stock,
      ordinal: (BigInt(chunkNo) << 32n) + BigInt(index)
    });
  }
  return [...latest.values()].sort((a, b) => a.sku.localeCompare(b.sku));
}

export async function splitIngestJob(jobId: string): Promise<void> {
  const jobResult = await pool.query<IngestJob>(
    `SELECT id::text, object_key, blob_sha256, blob_size_bytes::text, vendor_sequence::text,
            vendor_updated_at, next_byte_offset::text, next_chunk_no, splitting_complete
       FROM ingest_jobs WHERE id = $1`,
    [jobId]
  );
  const job = jobResult.rows[0];
  if (!job || job.splitting_complete) return;
  const filePath = resolveObjectPath(job.object_key);
  const split = await splitCsvRanges(
    filePath,
    Number(job.next_byte_offset),
    config.INGEST_CHUNK_ROWS,
    config.INGEST_SPLIT_BUDGET_MS
  );

  await withTransaction(async (client) => {
    const locked = await client.query<IngestJob>(
      `SELECT id::text, object_key, blob_sha256, blob_size_bytes::text, vendor_sequence::text,
              vendor_updated_at, next_byte_offset::text, next_chunk_no, splitting_complete
         FROM ingest_jobs WHERE id = $1 FOR UPDATE`,
      [jobId]
    );
    const current = locked.rows[0];
    if (!current || current.splitting_complete || current.next_byte_offset !== job.next_byte_offset) return;
    for (let index = 0; index < split.ranges.length; index += 1) {
      const range = split.ranges[index]!;
      const chunkNo = current.next_chunk_no + index;
      await client.query(
        `INSERT INTO ingest_chunks (job_id, chunk_no, byte_start, byte_end)
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
        [jobId, chunkNo, range.start, range.end]
      );
      await client.query(
        `INSERT INTO outbox_events (event_type, aggregate_type, aggregate_id, payload)
         VALUES ('ingest.chunk', 'ingest_chunk', $1, $2::jsonb)`,
        [`${jobId}:${chunkNo}`, JSON.stringify({ jobId, chunkNo })]
      );
    }
    await client.query(
      `UPDATE ingest_jobs
          SET status = CASE WHEN $4 THEN 'processing' ELSE 'splitting' END,
              next_byte_offset = $2, next_chunk_no = next_chunk_no + $3,
              total_chunks = total_chunks + $3, splitting_complete = $4, updated_at = now()
        WHERE id = $1`,
      [jobId, split.nextOffset, split.ranges.length, split.complete]
    );
    if (!split.complete) {
      await client.query(
        `INSERT INTO outbox_events (event_type, aggregate_type, aggregate_id, payload)
         VALUES ('ingest.split', 'ingest_job', $1, $2::jsonb)`,
        [jobId, JSON.stringify({ jobId })]
      );
    }
  });
}

export async function processIngestChunk(jobId: string, chunkNo: number): Promise<void> {
  const leaseToken = randomUUID();
  const claim = await withTransaction(async (client) => {
    const result = await client.query<{
      object_key: string;
      blob_sha256: string;
      vendor_sequence: string;
      vendor_updated_at: Date;
      byte_start: string;
      byte_end: string;
    }>(
      `UPDATE ingest_chunks c
          SET status = 'processing', attempts = attempts + 1,
              lease_token = $3, lease_expires_at = now() + interval '5 minutes', error = NULL
         FROM ingest_jobs j
        WHERE c.job_id = $1 AND c.chunk_no = $2 AND j.id = c.job_id
          AND (c.status = 'pending' OR (c.status = 'processing' AND c.lease_expires_at < now()))
      RETURNING j.object_key, j.blob_sha256, j.vendor_sequence::text, j.vendor_updated_at,
                c.byte_start::text, c.byte_end::text`,
      [jobId, chunkNo, leaseToken]
    );
    return result.rows[0] ?? null;
  });
  if (!claim) return;

  try {
    const text = await readRange(resolveObjectPath(claim.object_key), Number(claim.byte_start), Number(claim.byte_end));
    const rows = normalizeRows(text, chunkNo);
    const changedIds = await withTransaction(async (client) => {
      const chunk = await client.query(
        `SELECT 1 FROM ingest_chunks
          WHERE job_id = $1 AND chunk_no = $2 AND status = 'processing' AND lease_token = $3
            AND lease_expires_at > now()
          FOR UPDATE`,
        [jobId, chunkNo, leaseToken]
      );
      if (!chunk.rowCount) return [] as string[];
      const slugs = [...new Set(rows.map((row) => row.categorySlug))].sort();
      for (const slug of slugs) {
        await client.query(
          `INSERT INTO categories (slug, name) VALUES ($1, $1)
           ON CONFLICT (slug) DO NOTHING`,
          [slug]
        );
      }
      const categories = await client.query<{ id: string; slug: string }>(
        "SELECT c.id::text, c.slug FROM categories c WHERE c.slug = ANY($1::text[]) ORDER BY c.id FOR UPDATE",
        [slugs]
      );
      const categoryBySlug = new Map(categories.rows.map((row) => [row.slug, row.id]));
      const skus = rows.map((row) => row.sku);
      const existing = await client.query<{ id: string; sku: string }>(
        "SELECT p.id::text, p.sku FROM products p WHERE p.sku = ANY($1::text[]) ORDER BY p.id FOR UPDATE",
        [skus]
      );
      const idBySku = new Map(existing.rows.map((row) => [row.sku, row.id]));
      const inputs: ProductInput[] = rows.map((row) => ({
        ...(idBySku.get(row.sku) ? { id: idBySku.get(row.sku)! } : {}),
        categoryId: categoryBySlug.get(row.categorySlug)!,
        basePrice: row.basePrice
      }));
      const now = new Date();
      const rules = await loadRulesForProducts(client, inputs, now);
      const pricingEpoch = await client.query<{ epoch: string }>("SELECT epoch::text FROM pricing_state WHERE singleton_id");
      const payload = rows.map((row, index) => {
        const input = inputs[index]!;
        const resolved = resolvePrice(input, rules, now);
        return {
          sku: row.sku,
          name: row.name,
          category_id: input.categoryId,
          base_price: row.basePrice.toString(),
          stock: row.stock,
          effective_price: resolved.effectivePrice.toString(),
          promotion_id: resolved.promotionId,
          ordinal: row.ordinal.toString()
        };
      });
      const updated = await client.query<{ id: string }>(
        `INSERT INTO products
           (sku, name, category_id, base_price, stock, effective_price, applied_promotion_id,
            pricing_epoch, product_version, source_version, vendor_sequence, vendor_updated_at,
            vendor_blob_sha256, vendor_row_ordinal, source_job_id)
         SELECT v.sku, v.name, v.category_id, v.base_price, v.stock, v.effective_price,
                v.promotion_id, $2, 1, 1, $3, $4, $5, v.ordinal, $6
           FROM jsonb_to_recordset($1::jsonb)
                AS v(sku text, name text, category_id bigint, base_price bigint, stock integer,
                     effective_price bigint, promotion_id bigint, ordinal bigint)
         ON CONFLICT (sku) DO UPDATE SET
           name = EXCLUDED.name, category_id = EXCLUDED.category_id,
           base_price = EXCLUDED.base_price, stock = EXCLUDED.stock,
           effective_price = EXCLUDED.effective_price,
           applied_promotion_id = EXCLUDED.applied_promotion_id,
           pricing_epoch = EXCLUDED.pricing_epoch,
           product_version = products.product_version + 1,
           source_version = products.source_version + 1,
           vendor_sequence = EXCLUDED.vendor_sequence,
           vendor_updated_at = EXCLUDED.vendor_updated_at,
           vendor_blob_sha256 = EXCLUDED.vendor_blob_sha256,
           vendor_row_ordinal = EXCLUDED.vendor_row_ordinal,
           source_job_id = EXCLUDED.source_job_id,
           updated_at = now()
         WHERE products.vendor_sequence IS NULL
            OR (products.vendor_sequence, products.vendor_updated_at, products.vendor_blob_sha256, products.vendor_row_ordinal)
             < (EXCLUDED.vendor_sequence, EXCLUDED.vendor_updated_at, EXCLUDED.vendor_blob_sha256, EXCLUDED.vendor_row_ordinal)
         RETURNING id::text`,
        [JSON.stringify(payload), pricingEpoch.rows[0]!.epoch, claim.vendor_sequence,
          claim.vendor_updated_at, claim.blob_sha256, jobId]
      );
      await client.query(
        `UPDATE ingest_chunks
            SET status = 'done', rows_ok = $4, lease_token = NULL, lease_expires_at = NULL,
                completed_at = now(), error = NULL
          WHERE job_id = $1 AND chunk_no = $2 AND lease_token = $3`,
        [jobId, chunkNo, leaseToken, rows.length]
      );
      await client.query(
        `UPDATE ingest_jobs SET rows_ok = rows_ok + $2, updated_at = now() WHERE id = $1`,
        [jobId, rows.length]
      );
      await client.query(
        `UPDATE ingest_jobs j SET status = 'completed', completed_at = now(), updated_at = now()
          WHERE j.id = $1 AND j.splitting_complete
            AND NOT EXISTS (SELECT 1 FROM ingest_chunks c WHERE c.job_id = j.id AND c.status <> 'done')`,
        [jobId]
      );
      return updated.rows.map((row) => row.id);
    });
    await invalidateProducts(changedIds);
  } catch (error) {
    await pool.query(
      `UPDATE ingest_chunks
          SET status = 'failed', error = $4, lease_token = NULL, lease_expires_at = NULL
        WHERE job_id = $1 AND chunk_no = $2 AND lease_token = $3`,
      [jobId, chunkNo, leaseToken, error instanceof Error ? error.message : String(error)]
    );
    await pool.query(
      `UPDATE ingest_jobs SET status = 'failed', last_error = $2, updated_at = now() WHERE id = $1`,
      [jobId, error instanceof Error ? error.message : String(error)]
    );
    throw error;
  }
}
