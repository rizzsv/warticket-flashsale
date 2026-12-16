# W3 Requirements Traceability Matrix — Checkout Idempotent & Pembayaran

Source of truth: Linear milestone **W3 · Checkout idempotent & pembayaran** (project *War Tiket & Flash Sale (Go)*),
read directly through the Linear integration on 2026-12-16: the description of each of the six issues, their
relations, and the project document *"Aturan kerja & template issue"* (DoD standar). None of the issues has
comments, attachments, or linked documents.

Milestone goal (Linear): *"Selesai kalau double submit dan webhook dobel tetap menghasilkan satu order PAID."*

Status legend: ✅ verified with test evidence · 🟡 implemented, evidence pending merge · ⬜ not started.

## Dependency graph (Linear `blocks` / `blocked by`)

```
RIZ-20 (W1-10) ─▶ RIZ-21 ─▶ RIZ-22 ─▶ RIZ-23 ─▶ RIZ-24 ─▶ RIZ-25 ─▶ RIZ-26 ─▶ RIZ-27 (W4-01)
                                                  └──────▶ RIZ-28 (W4-02)
RIZ-17 (W1-07) ─▶ RIZ-22
```

It is a strict chain, so issues are implemented in that order, one branch and one PR each.

## DoD standar (applies to every issue)

| Item | How it is verified |
|---|---|
| Merged into `main` through a PR, CI green | PR squash-merged after owner approval. The repo has **no GitHub Actions**, so local gates (below) are the CI evidence. |
| Relevant tests (unit, integration, or load) | Per-issue rows below |
| Lint clean, no `TODO` without an issue number | `golangci-lint run ./...` + `grep -rn TODO` |
| Docs updated when behaviour, endpoints, or run steps change | Per-issue rows below |
| Every acceptance criterion checked | This matrix |

---

## RIZ-21 — W3-01 Middleware Idempotency-Key · ✅ Done (PR #16, `500aca3`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Identical sequential requests run once; byte-identical replay + header | AC1 | `internal/platform/idempotency/middleware.go` (`Handler`, `replay`), `store.go` (`Begin` → `OutcomeReplay`) | `TestIntegrationSequentialReplayIsByteIdentical`, `TestMiddlewareSequentialReplay` | ✅ |
| Identical parallel requests: one processed, the other 409 | AC2 | `ClaimKey` = `INSERT … ON CONFLICT DO NOTHING` (PK `(user_id, key)`), `OutcomeInProgress` → 409 | `TestIntegrationParallelSameKeyExecutesExactlyOnce` (20 contenders → 1 run, 20×409), `TestIntegrationRacingFirstRequestsOneWinner` | ✅ |
| Same key, different body → 422 | AC3 | `requestHash` (SHA-256), `OutcomeMismatch` → 422 | `TestIntegrationSameKeyDifferentPayloadIs422` | ✅ |
| Keys scoped per user | AC4 | PK `(user_id, key)`; `UserIDFunc` from the auth context | `TestIntegrationKeysAreScopedPerUser`, `TestMiddlewareUserIsolation` | ✅ |
| Missing key → 400 (step 1) | step | `IDEMPOTENCY_KEY_REQUIRED` / `_INVALID` | `TestMiddlewareValidationAndMismatch` | ✅ |
| 5xx deletes the row, 4xx is stored (step 6) | step | `execute` → `release` / `complete` | `TestIntegrationServerErrorReleasesKeyAndClientErrorIsReplayed` | ✅ |
| 24 h expiry (step 7) | step | `IDEMPOTENCY_TTL`, `ReclaimKey`, `RunCleanup` in worker | `TestIntegrationTTLExpiryAllowsFreshExecution`, `TestIntegrationDeleteExpiredOnlyRemovesOldKeys` | ✅ |
| DoD: pattern explained in `docs/design/idempotency.md` | DoD | `docs/design/idempotency.md` | file present | ✅ |

Note: the hash covers `method \0 request-URI \0 body`. The request-URI includes the query string, so this is a
stricter superset of Linear's `method + path + body`.

## RIZ-22 — W3-02 API checkout: reservasi jadi order dalam satu transaksi · 🟡 PR open

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Valid reservation → order `PENDING_PAYMENT`, reservation `CONVERTED` | AC1 | `internal/order/checkout.go` `Checkout` / `convertInTx` (`postgres.WithTx`) | `TestIntegrationCheckoutValidReservationBecomesPendingOrder` (HTTP, PG, Redis), `TestCheckoutValidReservationCreatesPendingOrderAndConvertsReservation` | 🟡 |
| Expired reservation → 410, no order | AC2 | `convertInTx`: status `EXPIRED` or `expires_at <= now` under the lock → `ErrReservationExpired` → 410 `RESERVATION_EXPIRED` | `TestIntegrationCheckoutExpiredReservationIs410AndCreatesNoOrder`, `TestCheckoutExpiredReservationReturnsExpiredAndCreatesNoOrder` | 🟡 |
| Another user's reservation → 404, existence not leaked | AC3 | `LockReservationForCheckout … WHERE id = $1 AND user_id = $2 FOR UPDATE` → `ErrReservationNotFound` → 404 | `TestIntegrationCheckoutForeignReservationIs404LikeMissingOne` (byte-identical 404 bodies), `TestCheckoutForeignAndMissingReservationsAreIndistinguishable` | 🟡 |
| Two checkouts with **different** keys → the second gets 409 (unique constraint) | AC4 | Reservation `CONVERTED` under the lock → `ErrAlreadyCheckedOut`; `orders.reservation_id UNIQUE` → `ErrDuplicateReservation` → 409 `ORDER_ALREADY_EXISTS` | `TestIntegrationCheckoutTwiceWithDifferentKeysSecondIs409`, `TestIntegrationCheckoutParallelDifferentKeysCreateOneOrder` (12 parallel → 1×201, 11×409), `TestCheckoutUniqueViolationIsConflictAndRollsBack` | 🟡 |
| No outbound HTTP inside the DB transaction | AC5 | `Checkout` calls `attachPaymentIntent` only after `WithTx` returns | Fake gateway probes from a second connection: order visible + order row not locked (`assertNoRPCInsideTx`); unit fake records `inTx` on every call. **Mutation test:** moving the call inside the tx fails both layers | 🟡 |
| Body `reservation_id`; route wrapped by W3-01 middleware (step 1) | step | `internal/order/handler.go`, `cmd/api/main.go` (`RequireAuth` → `idem.Handler`) | `TestIntegrationCheckoutSameKeyIsReplayedNotRepeated`, `TestCheckoutHandlerRequestValidation` | 🟡 |
| Total = category price from DB × qty (step 3, pitfall) | step | `GetCategoryPricing`; the request accepts only `reservation_id` (unknown fields rejected) | `TestCheckoutValidReservation…` (amount), `TestCheckoutHandlerRequestValidation/unknown_field`, `TestCheckoutRejectsOverflowingTotal` | 🟡 |
| Payment deadline on the order (`pay_before`, ~15 min) (step 4) | step | `ORDER_PAYMENT_TTL=15m`, migration `000004` | `TestIntegrationCheckoutValidReservationBecomesPendingOrder` (pay_before ≈ now+15m) | 🟡 |
| After commit: payment intent, store `payment_ref` (step 5) | step | `internal/order/payment` (`HTTPClient`, timeout, no `DefaultClient`), `SetPaymentRef` | `TestCreateIntentSendsContractAndReturnsRef`, `TestCreateIntentTimesOutInsteadOfWaitingForever` | 🟡 |
| 201 body: `order_id, status, amount, payment_ref, pay_before` (step 6) | step | `CheckoutResult` | `TestCheckoutHandlerSuccessReturns201WithContractFields` | 🟡 |
| Expired `PENDING_PAYMENT` orders swept, stock returned (step 7) | step | `internal/order/sweeper.go` `ExpirySweeper` (`FOR UPDATE OF o SKIP LOCKED`, `release_once.lua` keyed by reservation) run by `cmd/worker` | `TestIntegrationExpirySweeperExpiresUnpaidOrderAndReturnsStockOnce` (2 parallel sweepers → stock returned once), `TestExpirySweeper*` | 🟡 |
| Testing: unit test of the service with mock repo + mock payment client | testing | `checkout_test.go`, `fakes_test.go` | 15 service tests, `-race` (+6 handler, 5 sweeper, 6 payment client) | 🟡 |
| Testing: integration race of checkout vs sweeper near expiry, exactly one wins | testing | — | `TestIntegrationCheckoutVsSweeperRaceExactlyOneWins` (30 rounds, both sides won), `TestIntegrationCheckoutRaceDeterministicOrderings` | 🟡 |
| Audit (owner, PR #17 hold): 502 after commit must not be stored; same-key retry resumes without a duplicate | C3 | Middleware `execute`: `status >= 500` → `Release` (DELETE), never `Complete`; checkout `resumableOrder` | `TestIntegrationAudit502IsNotStoredAndSameKeyRetryResumesSameOrder`, `…ConcurrentSameKeyRetriesAfter502` (10 parallel → 1 execution, 9× `409 IDEMPOTENCY_IN_PROGRESS`), `…CrashAfterCommitRecoversWithSameKey` (2 cases), `…GatewayTimeoutWithUnknownOutcomeConverges`. Mutation "store 5xx as COMPLETED" → 4 tests fail. | 🟡 |
| DoD: W1-05 sequence diagram updated | DoD | `docs/design/reservation-flow.md` §1, §2, §3 (Alur 3 & 4), §4 (#2, #11–#13) | doc diff | 🟡 |
| Migration up/down | DoD standar | `migrations/000004_checkout_payment_deadline.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (4→3 keeps orders, 3→4 backfills, 4→0→4) | 🟡 |

## RIZ-23 — W3-03 Payment gateway simulator · ⬜ Not started

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Intent → pay → webhook sent with a valid signature | AC1 | — | — | ⬜ |
| Duplicate mode sends the same webhook twice with the same `event_id` | AC2 | — | — | ⬜ |
| Simulator runs in Docker Compose as a separate service | AC3 | — | — | ⬜ |
| API client has a timeout | AC4 | Delivered early in RIZ-22: `payment.NewHTTPClient(…, PAYMENT_TIMEOUT)` | `TestCreateIntentTimesOutInsteadOfWaitingForever`, `TestCreateIntentHonoursContextCancellation` | 🟡 |
| Unit test of the HMAC signing function (reused by W3-04) | testing | — | — | ⬜ |
| DoD: README explains the simulator and chaos modes | DoD | — | — | ⬜ |

## RIZ-24 — W3-04 Webhook pembayaran: verifikasi HMAC & update order idempotent · ⬜ Not started

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Wrong signature or stale timestamp → 401, order unchanged | AC1 | — | — | ⬜ |
| Same webhook 5× → order `PAID` once, `sold` incremented once | AC2 | — | — | ⬜ |
| `FAILED` webhook → order `FAILED`, Redis stock returned | AC3 | — | — | ⬜ |
| `PAID` after the order expired is caught as a special case, no oversell | AC4 | — | — | ⬜ |
| Unit tests: signature valid / wrong / stale | testing | — | — | ⬜ |
| Integration: 10 goroutines send the same event → `sold` +1 once | testing | — | — | ⬜ |
| DoD: order state diagram in `docs/` with every transition | DoD | — | — | ⬜ |

## RIZ-25 — W3-05 Rekonsiliasi stok Redis vs Postgres · ⬜ Not started

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Stock key deleted manually → correct value restored within ≤ 1 min | AC1 | — | — | ⬜ |
| Redis stock corrupted manually → difference logged, fixable via admin endpoint | AC2 | — | — | ⬜ |
| Reconciliation never oversells while running alongside reservations (tested) | AC3 | — | — | ⬜ |
| Integration: Redis flush during reservation traffic, then reconcile, total sold ≤ quota | testing | — | — | ⬜ |
| DoD: ADR-002 "Kalau Redis mati" section updated | DoD | — | — | ⬜ |

## RIZ-26 — W3-06 Test e2e checkout: double submit, webhook dobel & telat · ⬜ Not started

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| All scenarios exist and pass (double submit, different key, duplicate webhook, FAILED, expired checkout, PAID after expiry, forged signature) | AC1 | — | — | ⬜ |
| Stock invariant `sold + Redis stock + held = quota` checked at the end of every test | AC2 | — | — | ⬜ |
| Suite finishes in < 2 minutes | AC3 | — | — | ⬜ |
| DoD: W1-05 edge-case table links to test names | DoD | — | — | ⬜ |

---

## Conflicts and decisions

| # | Conflict | Affected | Resolution | Basis |
|---|---|---|---|---|
| C1 | `docs/design/reservation-flow.md` (W1-05) said an expired checkout returns **409** and that checkout runs **`IncrementSold`**. Linear RIZ-22 says **410** `RESERVATION_EXPIRED`, and RIZ-24 step 5 increments `sold` only on a `PAID` webhook. | RIZ-22, RIZ-24 | Linear wins: 410, and checkout does not touch `sold` or Redis. Doc updated. | Linear is the source of truth for scope. RIZ-24 explicitly owns finalising `sold`. |
| C2 | Linear orders RIZ-22 before RIZ-23, but the API payment client is RIZ-23 step 7, and RIZ-22 step 5 needs it. | RIZ-22, RIZ-23 | RIZ-22 ships the `payment.Client` interface and an HTTP client with a timeout. RIZ-23 builds the simulator against the same contract (`POST /intents` → `payment_ref`). | Dependency graph. No requirement changes. |
| C3 | Linear does not say what happens when the order commits but the payment intent call fails or times out. | RIZ-22 | Respond `502 PAYMENT_GATEWAY_UNAVAILABLE` (+`Retry-After`, `order_id`). The 5xx makes the idempotency middleware release the key. A retry with the **same** key resumes the order (`orders.checkout_key`); a **different** key still gets 409 (AC4 holds). Orders that are never paid expire and return their stock. | Fail-closed: no oversell, no double order. Documented in `reservation-flow.md` #12. |
| C4 | The order status `PAID_AFTER_EXPIRY` (RIZ-24 step 4) is not allowed by `chk_orders_status`. | RIZ-24 | To be added by RIZ-24's migration (`000005`). | Pending RIZ-24. |
| C5 | With `AUTO_PAY` and a 0 s delay (RIZ-23), a webhook can arrive **before** checkout stores `payment_ref`. Locking the order by `payment_ref` alone (RIZ-24 step 3) would then miss it. | RIZ-23, RIZ-24 | RIZ-24 must also resolve the order by the payload's `order_id` and check that the reference matches, or attach it if it is missing. | Pending RIZ-24. |
| C6 | Gateway timeout with unknown outcome: the intent may exist at the gateway while the API answered `502`. The API retries with the header `Idempotency-Key: <order_id>`, so it converges on one intent **only if the gateway deduplicates by that header**. RIZ-23's Linear criteria do not require this. | RIZ-22, RIZ-23 | No scope change. Left to the owner: either the RIZ-23 simulator honours the header, or a duplicate intent per order is accepted. Either way, only one order exists. RIZ-24 resolves payment by order, so it can mark that one order `PAID` at most once. | Owner decision pending. Recorded during the PR #17 audit, 2026-12-16. |
