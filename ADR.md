# ModaCo Architecture Decision Record

**Date:** 2026-08-21
**Status:** implementation spine complete; reduced local evidence recorded; production qualification remains designed work

This is the concise submission ADR distilled from the working `architecture-decisions.md`. It separates what this repository implements from production extensions that are intentionally only designed.

## Context and quality attributes

ModaCo needs ordinary catalog/promotion operations plus two load-bearing scenarios: a weekly vendor file of at least 500,000 rows that must pass through application pricing under a short-lived, bounded worker model; and a 50% Accessories sale that affects at least 50,000 products while read traffic spikes. A new product created during the sale must receive it immediately.

The priorities are correctness under concurrent writes, bounded work, recoverability, indexed reads, and an honest locally runnable submission.

## Delivery boundary

| Area | State in this repository |
|---|---|
| REST API, PostgreSQL schema/constraints, pure resolver | Implemented and tested |
| Resumable CSV split, chunk lease, app-layer pricing, source-ordered bulk upsert | Implemented |
| Durable recompute job, repeatable-read batches, monotonic readiness | Implemented and integration-tested |
| Transactional outbox, BullMQ relay/consumer, stable-key Redis cache | Implemented |
| Docker Compose, CI, 100k/500k generators, reduced demos | Implemented; measurements are environment-specific |
| Cloud adapters, cache epoch mirrors, retention jobs, audit export, global request idempotency, reconciliation, dashboards | Designed/documented; not submission blockers |
| Full qualification: 1M products and 2,000 rps for ten minutes | Designed production profile; no performance claim is made here |

## Decision 1 — One pricing core and a hybrid read model

**Decision.** Keep `resolvePrice(product, candidateRules, now)` pure and call it from product creation, ingestion, detail reads, and projection recomputation. Store `effective_price` on products for indexed listings; resolve a cache-miss detail read from currently committed rules.

**Why.** Computing discounts in a listing query prevents an index from satisfying `ORDER BY effective_price`. Fully materializing every read makes the highest-traffic detail endpoint wait for a 50,000-row job. The hybrid keeps list reads cheap while one function prevents two pricing definitions.

**Invariant.** Specificity wins first (product over category), then greatest saving, latest creation time, and greatest numeric ID. Money is bounded integer minor units; percentages are basis points and round the final unit price half-up. Every base-price/category writer must write the resolved projection in the same transaction. The `effective_price <= base_price` check intentionally turns a partial writer into a failed write rather than silent corruption.

**Trade-off.** Listing prices converge asynchronously. This is explicit in the API through `projectionRequestedEpoch` and `projectionReadyEpoch`.

## Decision 2 — PostgreSQL owns concurrency invariants

**Decision.** Use PostgreSQL 16 with a partial GiST exclusion constraint for overlapping active product promotions, one singular applied winner, half-open time ranges, and deterministic application precedence for product/category overlap.

**Why.** An application “check then insert” races. PostgreSQL range/exclusion support closes that race. Enumerating 50,000 products to prohibit every category/product candidate overlap would put the flash-sale work back in the HTTP transaction, so “at most one active promotion” means one applied winner at an instant.

**Trade-off.** PostgreSQL is a deliberate dependency, not a swappable persistence detail. `btree_gist`, partial indexes, `SKIP LOCKED`, and guarded upserts are reviewed SQL; Drizzle is retained for ordinary typed query access.

## Decision 3 — Commands are small; projection work is durable and fenced

**Decision.** A promotion mutation updates the rule, increments a singleton pricing epoch, bumps its scope version, creates a recompute ledger row, and writes an outbox event in one transaction. Workers update products in keyset batches under `REPEATABLE READ`. Each projection update is conditional on `products.pricing_epoch <= requested_epoch` and equality with the `source_version` read for that product; a stale job cannot pair its price with a newer epoch or overwrite changed pricing inputs. Readiness advances with `GREATEST` only after every job for that promotion/epoch completes.

**Why.** A synchronous 50,000-row update causes an unpredictable command latency and lock burst. A boolean “ready” can regress when overlapping jobs finish out of order; an epoch states what is ready.

**Trade-off.** `pricing_state` serializes promotion mutations. Expected promotion write volume makes that acceptable and observable. A sequence was rejected: three transactions can allocate epochs 10 and 11, commit 11 first, then let a stale epoch-10 operation commit after epoch 11. Allocation order is not commit order, so it cannot by itself provide the chosen serialization fence.

## Decision 4 — Ingest immutable blobs through resumable, application-priced chunks

**Decision.** Upload a CSV to object storage (a mounted local adapter here), submit the provider/client SHA-256 with the small job command, and validate only metadata plus the exact header in the HTTP path. The splitter's first worker invocation streams the full object once to verify that checksum, then splits it by quote-aware byte boundaries and persists `(job_id, chunk_no)` ranges. A continuation always resumes at a proven record boundary, so quote state is intentionally reset rather than persisted. Each chunk worker claims with a token and expiry, range-streams and parses outside a transaction, then locks the lease/category/product rows in canonical order and applies the shared resolver before a guarded bulk upsert.

Source precedence is lexicographic `(vendor_sequence, vendor_updated_at, blob_sha256, row_ordinal)`. Duplicates within a chunk keep the greatest row ordinal. The merge additionally requires the captured `source_version`, captured `product_version`, and a non-regressing `pricing_epoch`. Bounded batches use `jsonb_to_recordset` rather than COPY-to-staging: at 5,000 rows it keeps the guarded `ON CONFLICT` statement and transaction boundary explicit, so the unused COPY dependency was removed. Valid rows in a syntactically valid chunk proceed while invalid rows are counted. Structural parse/read failures retry three times, then the chunk enters `dead_letter` and only then makes the parent job failed. Manual retry resets that same ledger row. Immutable identity is an unconditional unique constraint, so failure never permits a competing job for the same object/checksum/configuration.

**Why.** Loading 500,000 rows into memory or one transaction violates the serverless constraints. Raw `COPY` into products bypasses application pricing. Small descriptor messages and persisted byte checkpoints survive process death.

**Trade-off.** Cross-chunk duplicate SKU arbitration depends on the source tuple and may cause an older chunk to become a no-op. The repository implements local mounted storage and BullMQ; S3/SQS or Azure adapters are a production extension.

## Decision 5 — Transactional outbox and at-least-once delivery

**Decision.** Domain transactions write `outbox_events`; a bounded relay claims with `FOR UPDATE SKIP LOCKED`, commits, publishes a deterministic event ID, then marks it published. Queue delivery is at-least-once. Consumers check `processed_events` before dispatch and insert the marker in the same PostgreSQL transaction as final job/boundary effects where possible; job uniqueness, conditional updates and lease tokens remain the primary crash-window fences.

**Why.** Publishing directly after a database commit loses work when the process dies in the gap; publishing before commit can expose uncommitted work. The outbox closes loss, while idempotent consumers handle the unavoidable publish/mark crash duplicate.

**Trade-off.** Published outbox and processed-event rows need bounded pruning in production. The policy is seven days for published transport rows and fourteen days for dedupe rows, with replay refused beyond the dedupe window; the pruning automation is documented rather than implemented in this take-home.

## Decision 6 — Keyset listings and bounded-stale detail caching

**Decision.** List by signed keyset cursor over `(effective_price, id)` with category binding and direction in the signature. Cache product detail under the constructible stable key `product:{id}` with a five-second absolute TTL and explicit deletion after known product writes.

**Why.** Deep `OFFSET` pages repeatedly scan discarded rows. A cache key containing category epoch cannot be built without first reading the product row; storing metadata in the value avoids that paradox. The implemented stable key makes the basic cache honest and small.

**Trade-off.** Projection changes can move products across pages between requests; cursors provide forward progress, not snapshot pagination. The implemented cache has bounded staleness. Production design adds category/product epochs inside the cached value, monotonic Redis/in-process mirrors, a fallback semaphore, jitter and singleflight. Mirror-lag-induced database fallback rate is an explicit dashboard signal, but those extensions are not claimed here.

## Failure-mode trace

| Failure | Covering decision/control |
|---|---|
| Two overlapping product promotions race | D2 exclusion constraint |
| Category and product rules both apply | D1 deterministic resolver |
| Worker dies after outbox publish | D5 deterministic ID and idempotent consumer |
| Worker dies mid-file | D4 persisted byte checkpoint/chunk ledger |
| Chunk lease expires and old worker returns | D4 token-conditional final update |
| Old vendor chunk finishes after a new one | D4 source-order guarded upsert |
| Older recompute finishes after newer mutation | D3 monotonic epoch guard/readiness |
| Product state or pricing input changes after a resolver snapshot | D3/D4 product/source-version comparisons reject the stale write |
| Promotion commits while a chunk is being parsed | D4 final-transaction rule refresh plus pricing/source guards |
| New product appears during a live sale | D1 resolves current category rule at insert |
| CSV contains quoted newlines | D4 quote-aware splitter and unit test |
| Client tampers with pagination state | D6 HMAC signature and query binding |
| Redis is unavailable | D6 cache operations fail open to PostgreSQL; TTL bounds entries already served by Redis |
| Published ledgers grow forever | D5 explicit retention policy; automation is design-only |

## Rejected alternatives

- Compute every price in the listing query: correct but destroys index-ordered listing performance.
- Synchronous category-wide update: simple but moves 50,000 writes into the HTTP latency path.
- Raw database import: violates the explicit application-pricing requirement.
- One 500,000-row transaction: unbounded memory/time/lock footprint and poor restart behavior.
- “Exactly once” queue claims: unavailable; idempotent at-least-once processing is the accurate contract.
- Global equality between a batch epoch and the current singleton: a later unrelated mutation can make valid earlier work retry forever; per-row monotonic guards are required.
- COPY-to-staging for 5,000-row chunks: viable at larger batches, but `jsonb_to_recordset` keeps the source/version predicates in one reviewed upsert and measured within the worker memory budget.

## Production qualification, not a take-home gate

The planned qualification profile uses 1,000,000 products, exactly 50,000 in the target category, pinned PostgreSQL/Redis/API/worker resources, and a ten-minute 2,000-rps workload after warm-up. It records p95/p99 latency, error rate, projection convergence, cache behavior, connection saturation, WAL, tuple updates, bloat, and replica lag. These are targets awaiting a controlled environment, not achieved claims.
