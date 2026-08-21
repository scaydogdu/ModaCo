import { z } from "zod";

const schema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  PORT: z.coerce.number().int().positive().default(3000),
  DATABASE_URL: z.string().default("postgres://modaco:modaco@localhost:5432/modaco"),
  REDIS_URL: z.string().default("redis://localhost:6379"),
  CURSOR_SECRET: z.string().min(16).default("modaco-local-cursor-secret"),
  STORAGE_ROOT: z.string().default("./storage"),
  INGEST_CHUNK_ROWS: z.coerce.number().int().positive().default(5000),
  INGEST_SPLIT_BUDGET_MS: z.coerce.number().int().positive().default(150_000),
  INGEST_MAX_ATTEMPTS: z.coerce.number().int().positive().default(3),
  PRODUCT_CACHE_TTL_SECONDS: z.coerce.number().int().positive().default(5),
  WORKER_CONCURRENCY: z.coerce.number().int().positive().default(4)
});

export const config = schema.parse(process.env);
