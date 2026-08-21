# ModaCo Promotion Management API

A working Node.js/Express/TypeScript take-home implementation of ModaCo's catalog and promotion service. It goes beyond CRUD in the two places the case study emphasizes:

- resumable, application-priced ingestion of vendor CSV files with 500,000+ rows;
- asynchronous propagation of a category flash sale to 50,000+ products while reads continue.

The implementation is intentionally a modular monolith. PostgreSQL owns durable state and invariants, Redis/BullMQ owns local background delivery, and the pure pricing resolver is shared by product creation, detail reads, ingestion, and projection recomputation.

## Run it

Requirements: Docker Desktop and Docker Compose.

```bash
docker compose up --build -d
curl http://localhost:3000/health
```

The Compose database and Redis ports are exposed as `55432` and `56379`, avoiding the common local defaults. The API remains at `http://localhost:3000`.

Seed a 100,000-product catalog containing exactly 50,000 Accessories products:

```bash
docker compose run --rm -e SEED_PRODUCTS=100000 -e SEED_ACCESSORIES=50000 api node dist/cli/seed.js
```

Generate and ingest a 500,000-row vendor file:

```bash
pnpm generate:vendor
pnpm demo:ingest
```

Run the flash-sale demonstration after seeding:

```bash
pnpm demo:flash
```

The demo commands write honest local measurements to `benchmark-results/`. They are reduced evidence runs, not production capacity claims.

## API

Money is represented as decimal strings in integer minor units. Percentage values are integer basis points (`5000` = 50%). Promotion intervals are half-open: `[startsAt, endsAt)`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/products?category=&sort=effective_price:asc&cursor=&limit=` | Signed keyset listing, category filter, effective-price ordering |
| `GET` | `/products/:id` | Cache-aside detail read, resolved against current rules on a miss |
| `POST` | `/products` | Create a product and apply an already-live category sale atomically |
| `POST` | `/promotions` | Create a product- or category-targeted promotion; returns `202` and projection status |
| `PUT` | `/promotions/:id/assignment` | Move a promotion to a product or category |
| `POST` | `/promotions/:id/cancel` | Idempotently cancel and enqueue recomputation |
| `GET` | `/promotions/:id` | Read authoritative rule and monotonic projection readiness |
| `POST` | `/ingest-jobs` | Start ingestion using `objectKey`, provider/client `sha256`, vendor sequence/time, and optional pricing-config version |
| `GET` | `/ingest-jobs/:id` | Inspect split/chunk progress and errors |
| `POST` | `/ingest-jobs/:id/retry` | Requeue failed chunks of the same logical job |

Example flash sale:

```bash
curl -X POST http://localhost:3000/promotions \
  -H 'content-type: application/json' \
  -d '{
    "name":"Accessories 50%",
    "discountType":"percentage",
    "value":"5000",
    "startsAt":"2026-08-21T00:00:00.000Z",
    "categoryId":"1"
  }'
```

The ingest command is intentionally small; the checksum is produced by the uploader or storage provider and verified by the splitter worker:

```bash
curl -X POST http://localhost:3000/ingest-jobs \
  -H 'content-type: application/json' \
  -d '{
    "objectKey":"vendor-500k.csv",
    "sha256":"<64 lowercase hex characters>",
    "vendorSequence":"2026082101",
    "vendorUpdatedAt":"2026-08-21T00:00:00.000Z"
  }'
```

## Architecture at a glance

```text
HTTP command ──transaction──> PostgreSQL domain rows + durable outbox
                                      │
                                      ▼
                                outbox relay
                                      │
                                      ▼
                                 Redis/BullMQ
                                      │
                    ┌─────────────────┴─────────────────┐
                    ▼                                   ▼
          bounded CSV chunk worker          bounded recompute worker
                    │                                   │
                    └──────────> PostgreSQL <───────────┘
                                      │
                                  Redis cache
```

The list endpoint reads the indexed `products.effective_price` projection. The high-traffic detail endpoint resolves currently committed rules with the same pure function, so it does not wait for a 50,000-row projection job. Every base-price writer writes `effective_price` atomically; the database check deliberately rejects partial price edits.

CSV splitting is quote-aware and persists byte checkpoints. The HTTP command reads only metadata and the header; the first splitter worker streams the object to verify its submitted SHA-256. Continuations begin at proven record boundaries and therefore need no serialized quote state. Chunk messages contain descriptors, not file bodies. Each chunk is claimed under a short fenced lease, parsed outside a transaction, then conditionally upserted by vendor source order, captured source/product versions, and a non-regressing pricing epoch. Invalid records are counted; structural failures retry three times before dead-lettering the chunk. Promotion mutations and ingest-job creation use a transactional outbox; consumers consult durable event markers and ledger fences because relay crashes may redeliver.

## Correctness and tests

```bash
pnpm typecheck
pnpm test:unit
pnpm db:migrate
RUN_INTEGRATION=1 pnpm test:integration
pnpm build
```

The suite covers exact minor-unit arithmetic, deterministic conflict precedence, half-open validity, signed cursor tamper rejection, complete range reads, quoted-newline boundaries, live-rule detail reads, stale epoch/source rejection, duplicate delivery, expired-lease fencing, ingest-versus-promotion ordering, row-level validation, dead-letter transition, and asynchronous projection convergence. GitHub Actions provisions PostgreSQL 16 and Redis 7 and runs the full suite.

## Scope honesty

The case-study spine is implemented: schema and constraints, shared `resolvePrice`, REST endpoints, resumable file ingestion, fenced chunks, recomputation with an epoch fence, transactional outbox, BullMQ worker, stable-key cache, Docker, tests, and reduced demonstrations.

The production extensions in [ADR.md](./ADR.md)—cloud queue/blob adapters, epoch-mirror cache validation, cursor key rotation, long-term retention automation, idempotency-result records, reconciliation, and the full 1M-product/2,000-rps qualification profile—are deliberately designed and documented, not represented as implemented.

## Submission documents

- [ADR.md](./ADR.md) — concise architecture decision record
- [AI_APPENDIX.md](./AI_APPENDIX.md) — transparent AI usage record
- `Form 5_AI Appendix.docx` — completed submission template

License: provided for case-study review; no production warranty is implied.
