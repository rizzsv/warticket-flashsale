# W3 Requirements Traceability Matrix — Checkout Idempotent & Pembayaran

Source of truth: Linear milestone **W3 · Checkout idempotent & pembayaran** (project *War Tiket & Flash Sale (Go)*),
read directly through the Linear integration on 2026-12-16: the description of each of the six issues, their
relations, and the project document *"Aturan kerja & template issue"* (DoD standar). None of the issues has
comments, attachments, or linked documents.

Milestone goal (Linear): *"Selesai kalau double submit dan webhook dobel tetap menghasilkan satu order PAID."*

Status legend: ✅ verified with test evidence · 🟡 implemented, evidence pending merge · ⬜ not started.

## Audit of the remaining scope (2026-12-16, before RIZ-23)

Re-read in Linear: RIZ-23..26 descriptions, acceptance criteria, testing, DoD, comments (only the C6 decision on RIZ-23),
relations, attachments (none) and sub-issues (none). Repository re-read: ADR-002, `reservation-flow.md`, migrations
000001–000004, the stock Lua scripts, reservation, checkout and idempotency code, `Makefile`, compose and `go.mod`.
Branch protection on `main`: PR required, 0 approvals, no required status checks, no force push or deletion.

| Issue | Goal | Acceptance criteria | Depends on | Output | Status at audit |
|---|---|---|---|---|---|
| RIZ-21 | Idempotency-Key middleware | 4 AC (see below) | RIZ-20 | PR #16 | Done |
| RIZ-22 | Transactional checkout | 5 AC + race test | RIZ-21, RIZ-17 | PR #17 `bd21bac` | Done |
| RIZ-23 | Payment simulator `cmd/paysim` | intent→pay→signed webhook; duplicate mode same `event_id`; Docker Compose service; API client timeout; HMAC unit test; README; **C6** | RIZ-22 | simulator, `webhooksig`, compose service | Backlog |
| RIZ-24 | `POST /v1/webhooks/payment` | 401 on bad/stale signature; 5× same webhook → PAID once, `sold` once; FAILED → stock back; PAID after expiry special, no oversell; 10 parallel duplicates | RIZ-23 | handler, migration `000005` | Backlog |
| RIZ-25 | Redis vs Postgres stock reconciliation | key deleted → correct ≤ 1 min; wrong value logged + admin fix; no oversell alongside reservations; flush-during-traffic test; ADR-002 | RIZ-24 | job, admin endpoint, migration `000006` | Backlog |
| RIZ-26 | E2E suite | 7 scenarios pass; stock invariant per test; < 2 min; W1-05 edge-case links | RIZ-25 | `make test-e2e`, `e2e` tag | Backlog |

Execution order follows the dependency chain: RIZ-23 → RIZ-24 → RIZ-25 → RIZ-26. Nothing marked `MISSING`: every issue
has a description, acceptance criteria, testing and DoD. New conflicts found by this audit are C7–C9 below.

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

## RIZ-22 — W3-02 API checkout: reservasi jadi order dalam satu transaksi · ✅ Done (PR #17, `bd21bac`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Valid reservation → order `PENDING_PAYMENT`, reservation `CONVERTED` | AC1 | `internal/order/checkout.go` `Checkout` / `convertInTx` (`postgres.WithTx`) | `TestIntegrationCheckoutValidReservationBecomesPendingOrder` (HTTP, PG, Redis), `TestCheckoutValidReservationCreatesPendingOrderAndConvertsReservation` | ✅ |
| Expired reservation → 410, no order | AC2 | `convertInTx`: status `EXPIRED` or `expires_at <= now` under the lock → `ErrReservationExpired` → 410 `RESERVATION_EXPIRED` | `TestIntegrationCheckoutExpiredReservationIs410AndCreatesNoOrder`, `TestCheckoutExpiredReservationReturnsExpiredAndCreatesNoOrder` | ✅ |
| Another user's reservation → 404, existence not leaked | AC3 | `LockReservationForCheckout … WHERE id = $1 AND user_id = $2 FOR UPDATE` → `ErrReservationNotFound` → 404 | `TestIntegrationCheckoutForeignReservationIs404LikeMissingOne` (byte-identical 404 bodies), `TestCheckoutForeignAndMissingReservationsAreIndistinguishable` | ✅ |
| Two checkouts with **different** keys → the second gets 409 (unique constraint) | AC4 | Reservation `CONVERTED` under the lock → `ErrAlreadyCheckedOut`; `orders.reservation_id UNIQUE` → `ErrDuplicateReservation` → 409 `ORDER_ALREADY_EXISTS` | `TestIntegrationCheckoutTwiceWithDifferentKeysSecondIs409`, `TestIntegrationCheckoutParallelDifferentKeysCreateOneOrder` (12 parallel → 1×201, 11×409), `TestCheckoutUniqueViolationIsConflictAndRollsBack` | ✅ |
| No outbound HTTP inside the DB transaction | AC5 | `Checkout` calls `attachPaymentIntent` only after `WithTx` returns | Fake gateway probes from a second connection: order visible + order row not locked (`assertNoRPCInsideTx`); unit fake records `inTx` on every call. **Mutation test:** moving the call inside the tx fails both layers | ✅ |
| Body `reservation_id`; route wrapped by W3-01 middleware (step 1) | step | `internal/order/handler.go`, `cmd/api/main.go` (`RequireAuth` → `idem.Handler`) | `TestIntegrationCheckoutSameKeyIsReplayedNotRepeated`, `TestCheckoutHandlerRequestValidation` | ✅ |
| Total = category price from DB × qty (step 3, pitfall) | step | `GetCategoryPricing`; the request accepts only `reservation_id` (unknown fields rejected) | `TestCheckoutValidReservation…` (amount), `TestCheckoutHandlerRequestValidation/unknown_field`, `TestCheckoutRejectsOverflowingTotal` | ✅ |
| Payment deadline on the order (`pay_before`, ~15 min) (step 4) | step | `ORDER_PAYMENT_TTL=15m`, migration `000004` | `TestIntegrationCheckoutValidReservationBecomesPendingOrder` (pay_before ≈ now+15m) | ✅ |
| After commit: payment intent, store `payment_ref` (step 5) | step | `internal/order/payment` (`HTTPClient`, timeout, no `DefaultClient`), `SetPaymentRef` | `TestCreateIntentSendsContractAndReturnsRef`, `TestCreateIntentTimesOutInsteadOfWaitingForever` | ✅ |
| 201 body: `order_id, status, amount, payment_ref, pay_before` (step 6) | step | `CheckoutResult` | `TestCheckoutHandlerSuccessReturns201WithContractFields` | ✅ |
| Expired `PENDING_PAYMENT` orders swept, stock returned (step 7) | step | `internal/order/sweeper.go` `ExpirySweeper` (`FOR UPDATE OF o SKIP LOCKED`, `release_once.lua` keyed by reservation) run by `cmd/worker` | `TestIntegrationExpirySweeperExpiresUnpaidOrderAndReturnsStockOnce` (2 parallel sweepers → stock returned once), `TestExpirySweeper*` | ✅ |
| Testing: unit test of the service with mock repo + mock payment client | testing | `checkout_test.go`, `fakes_test.go` | 15 service tests, `-race` (+6 handler, 5 sweeper, 6 payment client) | ✅ |
| Testing: integration race of checkout vs sweeper near expiry, exactly one wins | testing | — | `TestIntegrationCheckoutVsSweeperRaceExactlyOneWins` (30 rounds, both sides won), `TestIntegrationCheckoutRaceDeterministicOrderings` | ✅ |
| Audit (owner, PR #17 hold): 502 after commit must not be stored; same-key retry resumes without a duplicate | C3 | Middleware `execute`: `status >= 500` → `Release` (DELETE), never `Complete`; checkout `resumableOrder` | `TestIntegrationAudit502IsNotStoredAndSameKeyRetryResumesSameOrder`, `…ConcurrentSameKeyRetriesAfter502` (10 parallel → 1 execution, 9× `409 IDEMPOTENCY_IN_PROGRESS`), `…CrashAfterCommitRecoversWithSameKey` (2 cases), `…GatewayTimeoutWithUnknownOutcomeConverges`. Mutation "store 5xx as COMPLETED" → 4 tests fail. | ✅ |
| DoD: W1-05 sequence diagram updated | DoD | `docs/design/reservation-flow.md` §1, §2, §3 (Alur 3 & 4), §4 (#2, #11–#13) | doc diff | ✅ |
| Migration up/down | DoD standar | `migrations/000004_checkout_payment_deadline.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (4→3 keeps orders, 3→4 backfills, 4→0→4) | ✅ |

## RIZ-23 — W3-03 Payment gateway simulator · ✅ Done (PR #18, `036016c`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Intent → pay → webhook sent with a valid signature | AC1 | `internal/paysim` (`server.go`, `webhook.go`), `cmd/paysim` | `TestIntentPayDeliversSignedWebhook` (verified with `webhooksig.Verify` over the received raw bytes); manual run in Docker with an independent Python HMAC check → `signature_valid: true` | ✅ |
| Duplicate mode sends the same webhook twice with the same `event_id` | AC2 | `DUPLICATE_RATE` → second `Schedule` of the same `Event` (same marshalled bytes) | `TestDuplicateModeDeliversSameEventTwice` (2 deliveries, identical bytes, same `event_id`, both signatures valid), `TestDuplicateRateZeroDeliversOnce` | ✅ |
| Simulator runs in Docker Compose as a separate service | AC3 | `deploy/paysim.Dockerfile` (distroless, non-root), service `paysim` in `deploy/docker-compose.dev.yml` with `paysim -healthcheck` | `docker compose up -d --build --wait paysim` → `healthy`; intent → pay → webhook to the host verified | ✅ |
| API client has a timeout | AC4 | Delivered early in RIZ-22: `payment.NewHTTPClient(…, PAYMENT_TIMEOUT)` | `TestCreateIntentTimesOutInsteadOfWaitingForever`, `TestCreateIntentHonoursContextCancellation` (merged in PR #17) | ✅ |
| Step 1: intents in memory (map + mutex) | step | `IntentStore` | `TestIntentStore*` | ✅ |
| Step 2: `POST /intents/{ref}/pay?result=success\|failed`, webhook after a 0–3 s delay | step | `payIntent`, `DELAY_MAX` (default `3s`) | `TestWebhookWaitsRandomFractionOfDelayMax`, `TestRandomDelayStaysWithinDelayMax`, `TestPayErrors` | ✅ |
| Step 3: payload `event_id, payment_ref, order_id, status, amount, paid_at`; `X-Signature` = hex(HMAC(secret, ts + "." + body)), `X-Timestamp` | step | `Event`, `webhooksig.Signer.Sign` | `TestSignMatchesIndependentVector` (vector computed with Python `hmac`), `TestIntentPayDeliversSignedWebhook` (strict decode, no extra fields) | ✅ |
| Step 4: `AUTO_PAY=true` pays right after the intent is created | step | `createIntent` → `settle` | `TestAutoPayAndFailRate` | ✅ |
| Step 5: chaos `DUPLICATE_RATE`, `DELAY_MAX`, `FAIL_RATE` | step | `Chaos`, `Config.Validate` (rates in [0,1]) | `TestAutoPayAndFailRate`, `TestPayWithoutResultUsesFailRate`, `TestConfigDefaultsAndValidation` | ✅ |
| Step 6: retry on non-2xx, max 5, backoff | step | `Dispatcher.deliver` (`WEBHOOK_MAX_ATTEMPTS=5`, exponential from `WEBHOOK_BACKOFF`, cap 30 s, re-signed per attempt) | `TestWebhookIsRetriedUntilAccepted`, `TestWebhookGivesUpAfterMaxAttempts`, `TestUnreachableCallbackIsRetriedThenAbandoned`, `TestBackoffDoublesAndCaps` | ✅ |
| **C6:** same `Idempotency-Key` + payload → same intent; different payload → rejected; concurrency and timeouts never create a second intent | owner decision | `IntentStore.Create` (key → intent under one mutex), `422 IDEMPOTENCY_KEY_REUSED` | `TestIntentStoreConcurrentSameKeyCreatesOneIntent` (64 goroutines), `TestConcurrentAPIClientCallsForOneOrderCreateOneIntent` (30 calls through the real API client), `TestTimedOutCreateIsConvergedByRetry`, `TestCreateIntentIdempotencyKeyOverHTTP`, `TestIntentStoreSameKeyDifferentPayloadIsRejected` | ✅ |
| Unit test of the HMAC signing function (reused by W3-04) | testing | `internal/platform/webhooksig` (`Sign` + `Verify`, used by RIZ-24) | `webhooksig_test.go`: valid, wrong (6 cases), stale/future, malformed (10 cases); 100 % coverage | ✅ |
| Pitfall: no `http.DefaultClient` | pitfall | Dispatcher builds its own `http.Client{Timeout}` without redirects | `NewDispatcher` | ✅ |
| DoD: README explains the simulator and chaos modes | DoD | README § *Payment Gateway Simulator* | doc diff | ✅ |

## RIZ-24 — W3-04 Webhook pembayaran: verifikasi HMAC & update order idempotent · ✅ Done (PR #19, `942778e`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Wrong signature or stale timestamp → 401, order unchanged | AC1 | `WebhookHandler.receive`: raw body (≤ 64 KiB) → `webhooksig.Signer.Verify` (`hmac.Equal`, ±5 min) before any parsing; `401 INVALID_SIGNATURE`, reason only in a `WARN` log | `TestIntegrationWebhookBadSignatureOrStaleTimestampIs401` (no headers, foreign secret, tampered body, −6 min, +6 min → 401; order, `sold`, Redis and `processed_webhooks` unchanged), `TestWebhookHandlerRejectsUnsignedRequests` (no reason leaked, processor never called) | ✅ |
| Same webhook 5× → order `PAID` once, `sold` incremented once | AC2 | `processed_webhooks.event_id` PK, `INSERT … ON CONFLICT DO NOTHING` in the same transaction as the order and `sold` update | `TestIntegrationWebhookSameEventFiveTimesPaysOnce` (1 processed + 4 duplicate, `sold` +qty once, one row) | ✅ |
| `FAILED` webhook → order `FAILED`, Redis stock returned | AC3 | `PENDING_PAYMENT → FAILED`, then `release_once.lua` (`released:{reservation_id}`) after commit | `TestIntegrationWebhookFailedReturnsStockOnce` (Redis back to quota; a second, distinct `FAILED` event → `IGNORED`, no second release), `TestPaymentWebhookReleaseErrorDoesNotFailDelivery` | ✅ |
| `PAID` after the order expired is caught as a special case, no oversell | AC4 | `EXPIRED → PAID_AFTER_EXPIRY` + `paid_at`, `sold` and Redis untouched, `WARN` log "refund required" | `TestIntegrationWebhookPaidAfterExpiryIsFlaggedWithoutOverselling` (another buyer holds the whole quota again and can still pay), `TestIntegrationWebhookVsExpirySweeperRace` (20 rounds, both orderings consistent), `TestIntegrationSweeperSkipsOrderLockedByWebhook` | ✅ |
| Step 3: lock the order `FOR UPDATE` by `payment_ref` | step | `LockOrderForPaymentByRef` (`FOR UPDATE OF o`), fallback `LockOrderForPaymentByID` (C5) | `TestIntegrationWebhookBeforePaymentRefIsStored`, `TestPaymentWebhookFallsBackToOrderID` | ✅ |
| Step 4: only valid transitions; `PAID` again → ignore; out-of-order events | step | `PaymentWebhookService.transition` (table in `docs/design/reservation-flow.md` §2) | `TestPaymentWebhookTransitionTable` (9 state × event pairs), `TestIntegrationWebhookOutOfOrderEvents` (`FAILED` after `PAID` → `IGNORED`; `PAID` after `FAILED` → `REFUND_REQUIRED`) | ✅ |
| Step 5: `sold = sold + qty`, CHECK as the last guard | step | `IncrementSoldWithinQuota` (`WHERE sold + qty <= quota`); 0 rows → `REFUND_REQUIRED` (C9) | `TestIntegrationWebhookQuotaGuardNeverOversells`, `TestPaymentWebhookQuotaGuard` | ✅ |
| Step 7: 2xx right after commit | step | Every committed outcome → `200`; DB error → `500` with nothing committed | `TestWebhookHandlerResponses`, `TestIntegrationWebhookAbortedProcessingCommitsNothing` | ✅ |
| Signed payload still checked against the database | security | `mismatch`: `order_id`, `payment_ref`, `amount` must match → else `MISMATCH`; unknown order → `UNKNOWN_ORDER`; invalid payload → `400` | `TestIntegrationWebhookMismatchAndUnknownOrder`, `TestIntegrationWebhookSignedButInvalidPayloadIs400`, `TestPaymentEventValidate`, `TestWebhookHandlerRejectsInvalidPayloads`, `TestWebhookHandlerBodyLimit` | ✅ |
| Unit tests: signature valid / wrong / stale | testing | `internal/platform/webhooksig` (RIZ-23) + handler | `webhooksig_test.go` (100 %), `TestWebhookHandlerRejectsUnsignedRequests`, `TestSignatureFailureCategories` | ✅ |
| Integration: 10 goroutines send the same event → `sold` +1 once | testing | Same PK gate; concurrent inserts wait on the first and conflict | `TestIntegrationWebhookParallelDuplicatesSellExactlyOnce` (10 goroutines × 3 rounds, exactly 1 processed each round, `-race`) | ✅ |
| C5: checkout loses the race against the webhook | C5 | `CheckoutService.settledByWebhook`: same `payment_ref` on the order → return it instead of 409 | `TestIntegrationWebhookBeforePaymentRefIsStored` (checkout answers 201 `PAID`), `TestCheckoutWhenWebhookAlreadySettledTheOrder` | ✅ |
| API refuses to start without a valid webhook secret | config | `PAYMENT_WEBHOOK_SECRET` → `webhooksig.NewSigner` (≥ 32 bytes) in `cmd/api`; never logged | `TestNewSignerValidation` (RIZ-23); `.env.example` already provides a dev secret | ✅ |
| Migration up/down | DoD standar | `migrations/000005_payment_webhooks.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (5→4 refused while `PAID_AFTER_EXPIRY` exists, schema unchanged; resolved → 5→4→5; full 0↔latest) | ✅ |
| DoD: order state diagram in `docs/` with every transition | DoD | `docs/design/reservation-flow.md` §2 (diagram, transition table, processing steps), §3 sequence "Alur 5", §4 edge cases #3, #4, #14–#18; `docs/database-schema.md` §9 | doc diff | ✅ |

## RIZ-25 — W3-05 Rekonsiliasi stok Redis vs Postgres · ✅ Done (PR #20, `d79592c`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Stock key deleted manually → correct value restored within ≤ 1 min | AC1 | `reconcile.Service.Run`: once at worker start, then every `RECONCILE_INTERVAL` (default `1m`); missing key → `SET NX expected`, row `WARMED_UP`. Also at API startup and in the reservation lazy warm-up | `TestIntegrationReconcileRestoresDeletedKeyWithinInterval` (restored by the startup run and again within one interval, value = expected not quota − sold), `TestRunReconcilesAtStartupAndOnEveryTick`, `TestParse` (default `1m`, non-positive rejected) | ✅ |
| Redis stock corrupted manually → difference logged, fixable via admin endpoint | AC2 | Worker: log `WARN` + `stock_discrepancies` `REPORTED`. `POST /v1/admin/categories/{id}/reconcile?fix=true` (JWT + admin role): lower at once, raise only when quiet (C11), relative `adjust.lua`, advisory lock per category | `TestIntegrationReconcileReportsDriftAndAdminFixesIt` (+7 reported then fixed; 401/403; −4 deferred while busy then fixed when quiet; 404), `TestIntegrationReconcileParallelFixesCorrectOnce` (8 parallel fixes × 5 rounds → exactly one correction), `TestReconcileHandler*` | ✅ |
| Reconciliation never oversells while running alongside reservations (tested) | AC3 | Two-sample confirmation, relative delta, raise only when no `lock:resv:*:{event}` and no change in 30 s | `TestIntegrationReconcileFixAlongsideReservationsDoesNotOverAllocate` (fix mode 50× next to ~400 reservations + ~370 cancellations; end state exact, no `FIXED`). **Mutation test:** treating the category as always quiet fails it (45 held for quota 40) | ✅ |
| Integration: Redis flush during reservation traffic, then reconcile, total sold ≤ quota | testing | Flush mid-traffic, reconciliation running, then every HELD reservation checked out and paid through the real checkout and webhook services | `TestIntegrationReconcileRedisFlushDuringTrafficNeverOversells` (`sold ≤ quota`, `sold` = paid qty, Redis ≤ expected after a final fix run) | ✅ |
| Step 1: `ComputeExpectedStock(categoryID)` | step | One SQL statement (one snapshot): `quota − sold − Σ HELD − Σ PENDING_PAYMENT` (C7) | `TestIntegrationReconcileComputeExpectedStock` (HELD, overdue HELD, PENDING, PAID, FAILED, EXPIRED), `TestExpectedAvailable` | ✅ |
| Step 4: default report only; `fix=true` via Lua with the difference | step | `ModeReport` / `ModeFix`; `adjust.lua` (`current + delta`, clamped `[0, quota]`) | `TestIntegrationAdjustIsRelativeAndClamped` (concurrent reservations kept), `TestReconcileFixAppliesDelta`, `TestReconcileTransientDifferenceIsSkipped` | ✅ |
| Metric/log of differences | scope | `WARN` with expected, actual, difference, breakdown, source; run summary `INFO` per run (dashboard is W5-03) | `stock_discrepancies` rows asserted in the integration tests | ✅ |
| C8: both warm-ups use the expected formula | C8 | API startup `ReconcileAll(report, startup)` replaces `stock.WarmUpAll`; `reservation.WithExpectedStock` for the lazy warm-up | `TestIntegrationLazyWarmUpUsesExpectedStock`, `TestReservationServiceEdgeCasesTableDriven/lazy_warmup_uses_the_expected_stock_when_configured` | ✅ |
| Migration up/down | DoD standar | `migrations/000006_stock_discrepancies.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (6→5 drops only the table, 5→6) | ✅ |
| DoD: ADR-002 "Kalau Redis mati" section updated | DoD | ADR-002 §7 (formula, direction of drift, actions, residual risk C9) + `reservation-flow.md` edge cases #5, #19, #20 | doc diff | ✅ |

## RIZ-26 — W3-06 Test e2e checkout: double submit, webhook dobel & telat · ✅ Done (PR #21, `8e8fea2`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Real API over HTTP (`httptest.NewServer`) + containers + payment simulator, build tag `e2e` | scope | `test/e2e`; router from `internal/app.NewAPI` (the same wiring `cmd/api` now calls), `paysim` server + dispatcher over HTTP sending signed webhooks back, worker loops from `internal/app.RunWorker`; Testcontainers via `internal/testutil` (tag `integration \|\| e2e`) | every test below | ✅ |
| Step 1: helpers user + login + reservation | step | `register`/`login` through `/v1/auth`, admin creates the event through `POST /v1/admin/events`, `reserve` through `/v1/reservations` | harness | ✅ |
| Double submit, same key, parallel → 1 order | AC1 | idempotency middleware + checkout | `TestCheckout_DoubleSubmit_SameKey_CreatesOneOrder` (10 parallel; 201 same order or 409 `IDEMPOTENCY_IN_PROGRESS`; 1 order; 1 intent at the gateway) | ✅ |
| Same-key retry, no duplicate intent | AC1 (master prompt) | replay | `TestCheckout_RetrySameKey_ReplaysResponseWithoutNewIntent` (`Idempotent-Replayed: true`, identical body, 1 intent) | ✅ |
| Different keys, same reservation → 1 order, rest 409 | AC1 | checkout row lock | `TestCheckout_DifferentKeysSameReservation_OneOrderRestConflict` (8 parallel: exactly one 201, rest `ORDER_ALREADY_EXISTS`) | ✅ |
| Duplicate webhook (chaos duplicate 100%) → PAID once, sold +qty once | AC1 | `processed_webhooks` | `TestWebhook_Duplicate_MarksPaidOnce` (≥2 deliveries: one `processed`/`PAID`, rest `duplicate`; sold = 3; 1 row) | ✅ |
| Webhook FAILED → stock back | AC1 | `release_once` | `TestWebhook_Failed_ReturnsStock` (Redis back to quota, units reservable again) | ✅ |
| Expired reservation then checkout → 410 | AC1 | checkout deadline check + reservation sweeper | `TestCheckout_ExpiredReservation_Returns410` (410 before and after the worker sweep; no order, no intent; stock back) | ✅ |
| PAID after the order expired → special status, no oversell | AC1 | order expiry sweeper + `PAID_AFTER_EXPIRY` | `TestWebhook_PaidAfterOrderExpired_NoOversell` (worker expires the order, another buyer takes the whole quota, the late PAID → `PAID_AFTER_EXPIRY`, sold stays at quota) | ✅ |
| Forged signature → 401 | AC1 | `webhooksig` | `TestWebhook_ForgedSignature_Returns401` (wrong secret, missing signature, stale timestamp with the right secret, signature of another body; nothing recorded; the genuine webhook still works) | ✅ |
| No oversell / consistency under contention | master prompt | — | `TestFlashSale_ConcurrentBuyersHostileGateway_NoOversell` (20 buyers, quota 12, gateway fail 30 %, duplicates 50 %, delay ≤ 200 ms: sold = paid qty ≤ quota, every order settled, reconciliation `IN_SYNC`) | ✅ |
| Stock invariant `sold + Redis stock + held = quota` checked at the end of every test | AC2 | `newEnv` cleanup: deliver every pending webhook (`Dispatcher.Shutdown`), stop the worker, then check `sold + Redis + HELD + PENDING_PAYMENT = quota` for every category the test created | all 9 tests. **Mutation test:** FAILED webhook without stock release → the flash-sale test fails on the invariant alone | ✅ |
| Suite finishes in < 2 minutes | AC3 | `make test-e2e` without `-race` (C12); worker sweeps every 100 ms; deadlines moved in the database instead of waiting | 36.9 s test time (46 s with compilation); `-count=3`: 27/27 pass, 82 s | ✅ |
| Step 4: `make test-e2e` | step | `Makefile` | ran | ✅ |
| No fixed sleeps when waiting for webhooks | pitfall | `eventually` (poll every 20 ms, 15 s deadline) | harness | ✅ |
| DoD: W1-05 edge-case table links to test names | DoD | `reservation-flow.md` §4 rows #2, #3, #4, #8, #11, #13, #14, #15 | doc diff | ✅ |

---

## Conflicts and decisions

| # | Conflict | Affected | Resolution | Basis |
|---|---|---|---|---|
| C1 | `docs/design/reservation-flow.md` (W1-05) said an expired checkout returns **409** and that checkout runs **`IncrementSold`**. Linear RIZ-22 says **410** `RESERVATION_EXPIRED`, and RIZ-24 step 5 increments `sold` only on a `PAID` webhook. | RIZ-22, RIZ-24 | Linear wins: 410, and checkout does not touch `sold` or Redis. Doc updated. | Linear is the source of truth for scope. RIZ-24 explicitly owns finalising `sold`. |
| C2 | Linear orders RIZ-22 before RIZ-23, but the API payment client is RIZ-23 step 7, and RIZ-22 step 5 needs it. | RIZ-22, RIZ-23 | RIZ-22 ships the `payment.Client` interface and an HTTP client with a timeout. RIZ-23 builds the simulator against the same contract (`POST /intents` → `payment_ref`). | Dependency graph. No requirement changes. |
| C3 | Linear does not say what happens when the order commits but the payment intent call fails or times out. | RIZ-22 | Respond `502 PAYMENT_GATEWAY_UNAVAILABLE` (+`Retry-After`, `order_id`). The 5xx makes the idempotency middleware release the key. A retry with the **same** key resumes the order (`orders.checkout_key`); a **different** key still gets 409 (AC4 holds). Orders that are never paid expire and return their stock. | Fail-closed: no oversell, no double order. Documented in `reservation-flow.md` #12. |
| C4 | The order status `PAID_AFTER_EXPIRY` (RIZ-24 step 4) is not allowed by `chk_orders_status`. | RIZ-24 | Added by migration `000005` (constraint replaced; rollback refuses while such orders exist). | Resolved in RIZ-24. |
| C5 | With `AUTO_PAY` and a 0 s delay (RIZ-23), a webhook can arrive **before** checkout stores `payment_ref`. Locking the order by `payment_ref` alone (RIZ-24 step 3) would then miss it. | RIZ-23, RIZ-24 | RIZ-24 must also resolve the order by the payload's `order_id` and check that the reference matches, or attach it if it is missing. | Resolved in RIZ-24: lock by `payment_ref`, fall back to `order_id`, attach the reference on transition; checkout then returns the settled order instead of 409. |
| C6 | Gateway timeout with unknown outcome: the intent may exist at the gateway while the API answered `502`. The API retries with the header `Idempotency-Key: <order_id>`, so it converges on one intent **only if the gateway deduplicates by that header**. RIZ-23's Linear criteria do not require this. | RIZ-22, RIZ-23 | No scope change. Left to the owner: either the RIZ-23 simulator honours the header, or a duplicate intent per order is accepted. Either way, only one order exists. RIZ-24 resolves payment by order, so it can mark that one order `PAID` at most once. | **Decided by the owner (2026-12-16): option 1.** The simulator honours `Idempotency-Key`; one order yields exactly one intent per key. Implemented in RIZ-23 (see its C6 row). |
| C7 | RIZ-25 step 1 subtracts only "HELD **not yet expired**". An expired HELD reservation that the sweeper has not processed yet still holds its units in Redis; the sweeper returns them later with `release_once`. Leaving them out of `expected` would return those units twice (once by reconciliation, once by the sweeper): over-allocation, against AC3. | RIZ-25 | `expected = quota − sold − Σqty(all HELD) − Σqty(all PENDING_PAYMENT)`. A row leaves the formula only when its status changes, which is exactly when the sweeper returns its stock. | AC3 (no oversell) outranks the wording of a technical step. Recorded at the audit before RIZ-23. Implemented in RIZ-25 (`ComputeExpectedStock`). |
| C8 | Both existing Redis warm-ups use `quota − sold` and ignore HELD and PENDING_PAYMENT: API startup (`cmd/api/main.go`, `WarmUpAll`) and the reservation service's lazy warm-up (`reserveStockWithLazyWarmUp`). After a Redis restart this overstates stock. ADR-002 already says warm-up should use `quota − sold − active_held`. | RIZ-25 | RIZ-25 step 3 ("key missing → set to `expected`") covers it: both warm-ups use the same expected-stock computation. | ADR-002 + RIZ-25 step 3. Resolved in RIZ-25; `stock.WarmUpAll` (only used by the API startup, no tests) removed. |
| C9 | A reservation decrements Redis **before** inserting its HELD row. If Redis loses its data exactly while some reservations are in that window, their decrements are lost and the rebuilt counter is too high by their quantity. No formula over PostgreSQL can see rows that are not committed yet. | RIZ-25, RIZ-24 | Bounded by the requests in flight at that instant. The final guard stays `CHECK (sold <= quota)`, and RIZ-24 handles a PAID that would exceed quota without overselling or retry loops. Documented in ADR-002 "Kalau Redis mati". | Residual risk, not removable within RIZ-25's design without changing the reservation path. RIZ-25 found the mirror case (a release committed before the warm-up computes `expected` but applied to Redis after it) and documented both in ADR-002 §7; RIZ-24's quota guard and the flush test cover them. |
| C10 | RIZ-24 step 4 names only `PENDING_PAYMENT → PAID/FAILED`, `PAID` again → ignore, and `EXPIRED + PAID → PAID_AFTER_EXPIRY`. It does not cover `PAID` for a `FAILED` order, a `PAID` that would exceed quota (C9), a payload that does not match its order, or when "expired" starts (`pay_before` passed vs status `EXPIRED`). | RIZ-24 | No new order state. `FAILED + PAID` and over-quota `PAID` → order unchanged, outcome `REFUND_REQUIRED` + `ERROR` log; mismatch → `MISMATCH`; unknown order → `UNKNOWN_ORDER`; everything else → `IGNORED`. "Expired" = status `EXPIRED` (stock already returned); a `PAID` that locks an overdue order before the sweeper still sells, because its stock is still held. | Step 4 "transisi yang valid aja" and the pitfall "aturan transisi state yang ngejaga": unknown cases are recorded and never sell or release stock (fail closed). Outcomes stored in `processed_webhooks.outcome` for refunds. |
| C11 | RIZ-25 step 4 allows `fix=true` to "set to expected while the event is quiet, or use Lua with the difference", and the pitfall warns that aggressive fixes overwrite fresh decrements. Work in flight (a reservation between its Redis decrement and its commit, a release between its commit and its Redis step) makes Redis look below expected, and can do so identically in two samples. | RIZ-25 | Lua with the difference (`adjust.lua`), serialised per category. Redis above expected is lowered at once (in-flight work can only hide excess, never fake it). Redis below expected is raised only when quiet: no reservation lock for the event and no reservation/order change in the last 30 s; otherwise `DEFERRED` (recorded), and the admin retries. The worker stays in report mode. | Linear's "saat event lagi gak rame" made enforceable. Measured: 4–11 stable false deficits per test run; the mutation test without the quiet check over-allocates. |
| C12 | Every test suite in the repo runs with `-race`, but RIZ-26 AC3 requires the e2e suite to finish in < 2 minutes. bcrypt cost 12 (W1-04, pure Go) takes 5.1 s per hash under the race detector and 0.37 s without (measured), and every e2e test registers and logs in at least two users through the API. With `-race` the suite took 350 s. | RIZ-26 | `make test-e2e` runs without `-race`. The production bcrypt cost is not changed and no test-only auth shortcut is added. Every code path the suite drives already runs with `-race` in `make test` and `make test-integration`. | AC3 is explicit; the race requirement is a repo convention, and it stays covered by the other suites. Documented in the Makefile and README. |
