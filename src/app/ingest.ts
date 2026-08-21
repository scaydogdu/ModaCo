import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { open, stat } from "node:fs/promises";
import path from "node:path";
import { parse } from "csv-parse/sync";
import { config } from "../config.js";
import { pool, withTransaction } from "../infra/db.js";
import { firstRecordBoundary } from "../ingest/csv-boundaries.js";

const expectedHeader = ["sku", "name", "category_slug", "base_price", "stock"];

export function resolveObjectPath(objectKey: string): string {
  if (!/^[a-zA-Z0-9._/-]+$/.test(objectKey) || objectKey.includes("..")) {
    throw Object.assign(new Error("invalid objectKey"), { status: 422 });
  }
  const uploads = path.resolve(config.STORAGE_ROOT, "uploads");
  const resolved = path.resolve(uploads, objectKey);
  if (!resolved.startsWith(`${uploads}${path.sep}`) && resolved !== uploads) {
    throw Object.assign(new Error("objectKey escapes upload storage"), { status: 422 });
  }
  return resolved;
}

async function sha256(filePath: string): Promise<string> {
  const hash = createHash("sha256");
  await new Promise<void>((resolve, reject) => {
    createReadStream(filePath).on("data", (chunk) => hash.update(chunk)).on("end", resolve).on("error", reject);
  });
  return hash.digest("hex");
}

export interface CreateIngestJobInput {
  objectKey: string;
  vendorSequence: bigint;
  vendorUpdatedAt: Date;
  pricingConfigVersion?: string | undefined;
}

export async function createIngestJob(input: CreateIngestJobInput) {
  const filePath = resolveObjectPath(input.objectKey);
  const metadata = await stat(filePath).catch(() => null);
  if (!metadata?.isFile() || metadata.size === 0) {
    throw Object.assign(new Error("uploaded object not found or empty"), { status: 404 });
  }
  const headerEnd = await firstRecordBoundary(filePath);
  const file = await open(filePath, "r");
  const headerBuffer = Buffer.alloc(headerEnd);
  try {
    await file.read(headerBuffer, 0, headerEnd, 0);
  } finally {
    await file.close();
  }
  const headerText = headerBuffer.toString("utf8");
  const parsed = parse(headerText, { relax_quotes: false }) as string[][];
  const header = parsed[0]?.map((value) => value.trim()) ?? [];
  if (JSON.stringify(header) !== JSON.stringify(expectedHeader)) {
    throw Object.assign(new Error(`CSV header must be ${expectedHeader.join(",")}`), { status: 422 });
  }
  const digest = await sha256(filePath);
  const eventId = randomUUID();
  const jobId = randomUUID();
  const version = input.pricingConfigVersion ?? "v1";
  const existing = await pool.query<{ id: string }>(
    `SELECT id::text FROM ingest_jobs
      WHERE object_key = $1 AND blob_sha256 = $2 AND pricing_config_version = $3
        AND status <> 'failed'`,
    [input.objectKey, digest, version]
  );
  if (existing.rows[0]) return getIngestJob(existing.rows[0].id);

  await withTransaction(async (client) => {
    await client.query(
      `INSERT INTO ingest_jobs
         (id, object_key, blob_sha256, blob_size_bytes, pricing_config_version,
          vendor_sequence, vendor_updated_at, header, next_byte_offset)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)`,
      [jobId, input.objectKey, digest, metadata.size, version, input.vendorSequence.toString(),
        input.vendorUpdatedAt, JSON.stringify(header), headerEnd]
    );
    await client.query(
      `INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload)
       VALUES ($1, 'ingest.split', 'ingest_job', $2, $3::jsonb)`,
      [eventId, jobId, JSON.stringify({ jobId })]
    );
  });
  return getIngestJob(jobId);
}

export async function getIngestJob(id: string) {
  const job = await pool.query(
    `SELECT id::text, object_key AS "objectKey", blob_sha256 AS "sha256",
            blob_size_bytes::text AS "sizeBytes", status,
            next_byte_offset::text AS "nextByteOffset", total_chunks AS "totalChunks",
            rows_ok::text AS "rowsOk", rows_failed::text AS "rowsFailed",
            splitting_complete AS "splittingComplete", last_error AS "lastError",
            created_at AS "createdAt", completed_at AS "completedAt"
       FROM ingest_jobs WHERE id = $1`,
    [id]
  );
  if (!job.rows[0]) throw Object.assign(new Error("ingest job not found"), { status: 404 });
  const counts = await pool.query<{ status: string; count: string }>(
    "SELECT status, count(*)::text AS count FROM ingest_chunks WHERE job_id = $1 GROUP BY status",
    [id]
  );
  return { ...job.rows[0], chunks: Object.fromEntries(counts.rows.map((row) => [row.status, row.count])) };
}

export async function retryIngestJob(id: string) {
  return withTransaction(async (client) => {
    const job = await client.query("SELECT id FROM ingest_jobs WHERE id = $1 FOR UPDATE", [id]);
    if (!job.rowCount) throw Object.assign(new Error("ingest job not found"), { status: 404 });
    const chunks = await client.query<{ chunk_no: number }>(
      `UPDATE ingest_chunks
          SET status = 'pending', error = NULL, lease_token = NULL, lease_expires_at = NULL
        WHERE job_id = $1 AND status = 'failed'
      RETURNING chunk_no`,
      [id]
    );
    await client.query("UPDATE ingest_jobs SET status = 'processing', last_error = NULL WHERE id = $1", [id]);
    for (const chunk of chunks.rows) {
      await client.query(
        `INSERT INTO outbox_events (event_type, aggregate_type, aggregate_id, payload)
         VALUES ('ingest.chunk', 'ingest_chunk', $1, $2::jsonb)`,
        [`${id}:${chunk.chunk_no}`, JSON.stringify({ jobId: id, chunkNo: chunk.chunk_no })]
      );
    }
    return { id, requeuedChunks: chunks.rowCount };
  });
}
