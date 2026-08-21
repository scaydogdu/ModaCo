# Reduced local evidence

These are reproducible development measurements, not production SLO claims. The full qualification profile is deliberately left in `ADR.md` as designed work.

## Environment

- Apple M2 Max, 32 GiB RAM, macOS 26.5.2
- Node.js 23.10.0
- PostgreSQL 16.8 in an isolated temporary data directory
- one sequential worker process; PostgreSQL on loopback
- Redis deliberately unavailable to exercise the cache fail-open path
- `/usr/bin/time -l` recorded whole-process wall time and maximum resident set

## 500,000-row vendor ingestion

Input: generated CSV with 500,000 data records, including a quoted newline; `INGEST_CHUNK_ROWS=5000`.

| Result | Measurement |
|---|---:|
| Persisted products | 500,000 |
| Chunks | 100 done / 0 failed |
| Rows accepted / failed | 500,000 / 0 |
| Pipeline elapsed time | 12.933 s |
| Whole process wall time | 13.77 s |
| Maximum resident set | 288,243,712 bytes (274.9 MiB) |

This invoked the real immutable-file validation, streaming SHA-256, quote-aware byte splitter, durable job/chunk rows, application `resolvePrice`, guarded vendor-source upsert, and job completion logic. It called handlers sequentially rather than measuring BullMQ scheduling or concurrent worker throughput.

## Accessories flash sale

Input: the ingested catalog contained 50,000 Accessories products. One additional product was created after the rule committed and before recomputation, so the corrected evidence covered 50,001 rows.

| Result | Measurement |
|---|---:|
| Promotion command commit | 11 ms |
| Projection ready | 1.728 s after command start |
| Rows with the winning promotion | 50,001 / 50,001 |
| New product base/effective price | 10,001 / 5,001 minor units |
| Whole process wall time | 2.60 s |
| Maximum resident set | 194,166,784 bytes (185.2 MiB) |

The first evidence attempt caught a text-alias ordering defect in numeric keyset pagination. The query selected `id::text AS id` and used unqualified `ORDER BY id`, causing PostgreSQL to sort the output alias lexicographically and skip IDs. The implementation now orders by qualified numeric `p.id`, and the integration suite includes a 10,005-row regression that crosses the lexical boundary.

## Reproduce

The supported reviewer path is Docker Compose as documented in the root README. To collect new JSON summaries:

```bash
pnpm generate:vendor
pnpm demo:ingest
pnpm demo:flash
```

Absolute timings will vary with storage, database configuration, process concurrency, and cache state. Only the row/chunk correctness results are expected to be invariant.
