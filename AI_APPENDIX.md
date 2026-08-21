# Form 5 — AI Appendix

## Tool manifest

| Tool / model | Purpose | Scope |
|---|---|---|
| OpenAI Codex, GPT-5 family | Architecture review, counterexample analysis, implementation drafting, test and documentation assistance | Repository architecture, TypeScript/SQL implementation, tests, ADR and appendix |
| Local verification toolchain | TypeScript compiler, Vitest, PostgreSQL/Redis integration environment, Docker build and DOCX rendering | Mechanical verification and artifact QA; not used to invent business requirements |

## Usage approach

| Stage | How AI was used | Human control |
|---|---|---|
| Architecture | Critiqued the draft as a staff software architect, traced concurrency interleavings, and proposed bounded alternatives | The candidate selected domain semantics, delivery scope, and accepted trade-offs |
| Implementation | Converted the chosen decisions into a runnable modular monolith and generated focused tests | The candidate supplied the case-study constraints, repeatedly challenged over-design, and required corrections |
| Verification and writing | Helped run compiler/tests, check schema/API consistency, and condense the long-form record | The candidate decides what is submitted and remains responsible for every claim |

## Two critical prompts

1. “Go over it as a staff software architect to check every detail.” The input included the case-study brief and the evolving `architecture-decisions.md`; the desired output was an adversarial correctness and deliverability review rather than stylistic approval.
2. “I have created this repository … let's make what the case study asks from us into that repository so that I can share. Use architecture-decisions.md on decisions.” The desired output was working, verified code plus the required ADR and AI appendix, with designed production extensions clearly separated from implemented scope.

## Challenges, errors, and corrections

| Challenge / initial suggestion | Correction and result |
|---|---|
| An epoch-bearing cache key included the category epoch, but category ID was only available from the product row the cache was meant to avoid reading. | Replaced it with the stable key `product:{id}`. The production design stores category/product versions in the payload and validates them against mirrors; the take-home uses an absolute TTL and explicit invalidation. |
| A non-blocking PostgreSQL sequence was suggested instead of the singleton pricing-state row. | A three-transaction trace disproved it: epoch allocation order does not guarantee commit order, so a stale lower epoch may commit after a higher one. The singleton serialization point was retained and its write-throughput trade-off documented. |
| The design accumulated production-grade fault tests, retention systems and full load gates that would take weeks, making the submission fail its own gate. | Tiered each decision as implemented, split, or designed/documented. The runnable spine and reduced demonstrations became the submission gate; full qualification remains explicit future work. |
| A later code review found that the ADR claimed pricing/source fences and event deduplication that the initial SQL did not actually enforce; it also found a single-read range bug. | Added explicit epoch, source-version and product-version predicates; a real processed-event lookup; complete range streaming; and regressions for stale recompute, duplicate delivery, lease expiry, and ingest/promotion ordering. Re-ran both scale demonstrations rather than retaining measurements from the prior code. |

## Contribution ratio

Estimated contribution to the submitted artifact: **AI 70% / human 30%** by volume. AI produced a large share of the draft code and prose. Human contribution is smaller by volume but decisive: interpreting the assignment, defining business precedence, challenging incorrect or excessive proposals, selecting trade-offs, and accepting responsibility for verification and submission.

## Key takeaway

AI was most valuable as a fast architecture and implementation partner, but confident suggestions still required executable tests and transaction interleavings. The strongest outcome came from treating AI output as reviewable engineering material—not as evidence—and from shrinking an over-complete design into an honest working submission.
