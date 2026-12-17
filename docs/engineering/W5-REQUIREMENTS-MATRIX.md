# W5 Requirements Traceability Matrix — Waiting Room, Rate Limit & Load Test

Source of truth: Linear milestone **W5 · Waiting room, rate limit & load test** (project *War Tiket & Flash Sale
(Go)*). Milestone goal: "Waiting room dengan token giliran, rate limiting token bucket, dashboard admin, load test k6
5.000 VU vs 1.000 tiket. Selesai kalau hasil load test (terjual tepat 1.000, p95, p99, error rate) tercatat di
README."

Legend: ✅ done with evidence · 🟡 implemented, PR pending · ⬜ not started · ➖ not applicable.

## Audit (2026-12-17, before RIZ-34)

| Item | Finding |
|---|---|
| Issues in milestone | 5: RIZ-34 (W5-01, Urgent), RIZ-35 (W5-02, High), RIZ-36 (W5-03, Medium), RIZ-37 (W5-04, Urgent), RIZ-38 (W5-05, Urgent); all Backlog, no comments, no attachments |
| Project documents | "Aturan kerja & template issue" only (one issue = one branch = one PR, squash merge, Conventional Commits, DoD, ADR format `docs/adr/NNN-judul.md`) |
| Baseline | `main` = `origin/main` = `7638849` (W4 closed), working tree clean, no open PRs, W0–W4 issues Done |
| Existing pieces reused | `auth.RequireAuth`/`RequireRole`, `httpx` error envelope, chi `ClientIPFromRemoteAddr` (no proxy header trusted), `catalog.Service.GetEventDetail` (3 s Redis cache), `stock.RedisStore`, `internal/dlq`, `reconcile`, `report`, paysim `AUTO_PAY`, Testcontainers helpers |
| Not present | `loadtest/` (placeholder only), k6 (not installed), pprof endpoint, admin HTML page |
| Machine | AMD Ryzen 7 7735HS (16 threads), 15 GB RAM on Windows; WSL 2 + Docker Desktop limited to 6 CPUs / 4 GB by the user's global `.wslconfig` (not changed) |

## Dependency graph (Linear `blocks` / `blocked by`)

```
RIZ-33 (W4, Done) → RIZ-34 → RIZ-35 → RIZ-36 → RIZ-37 → RIZ-38 → RIZ-39 (W6, out of scope)
```

## Interpretations and conflicts (recorded before implementation)

| # | Topic | Linear text | Decision | Reason |
|---|---|---|---|---|
| W1 | Queue score (RIZ-34 step 1) | `ZADD NX queue:{event} <timestamp_ns> <user_id>` | Score = `INCR queue:{event}:seq`; still `ZADD NX`, `ZRANK`, `ZPOPMIN` | Sorted-set scores are float64: ns timestamps (~1.7e18) round to ~256 ns, and API instances' clocks differ. A sequence is exact join order at Redis ("urutan berdasar waktu masuk"). |
| W2 | Admission rate with several workers (RIZ-34 pitfall) | "Jalanin di worker atau pakai lock" | Worker job + allowance from Redis `TIME` inside one Lua script | Rate holds for any number of workers and irregular ticks; no lock lease to tune. |
| W3 | Default `ADMIT_RATE` | not given; "config atau endpoint"; RIZ-38 tunes it | `QUEUE_ADMIT_RATE=50` default + per-event admin override | Operational setting, not a business rule; tuned with data in RIZ-38. |
| W4 | `SOLD_OUT` (RIZ-34 step 5) | "semua yang masih antre dapat status SOLD_OUT (berhentiin antrean)" | Admission stops while every category's Redis stock is 0; waiting users see `SOLD_OUT`; their places are kept and admission resumes if stock comes back | Stock returns when holds expire or payments fail; dropping the queue would lose the order. |
| W5 | Token single use (RIZ-34 step 4) | "Satu token cuma bisa dipakai buat satu reservasi sukses" | `jti` = admission id claimed with `SET NX` for the request, kept on 201, given back otherwise | A failed attempt (sold out, validation) does not burn the user's turn; parallel requests with one token reach the handler once. |
| W6 | Token format | "JWT pendek atau HMAC" | HS256 JWT, key derived from `JWT_SECRET`, `aud=warticket-queue` | No new secret to manage; cannot be confused with an access token. |
| W7 | Rate limit values (RIZ-35) | "misal reservasi 5/menit per user, join antrean 10/menit per IP, katalog 60/menit per IP" | These three are the defaults, overridable by env `RATE_LIMIT_*` | Values taken from the issue, none invented; env lets tests and the load test state their own. |
| W8 | Key for per-IP rules when logged in | step 2 "user_id dari context, fallback IP" vs examples "per IP" | `Rule.ByIP`: join and catalog always per IP, reservation per user (IP when anonymous) | Both texts hold: the default key is user-then-IP, the examples name IP for two rules. |
| W9 | "Request ke-6 dalam 1 menit" vs token bucket | AC1 | Burst of 5, then 1 token per 12 s; the 6th request in quick succession is refused | Token bucket is prescribed by the issue; ADR-004 § 3 states that spread-out requests can exceed 5 in a rolling minute. |
| W10 | `RateLimit-*` headers | "header `RateLimit-*`" | `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset` (three-field form of the IETF draft) + `Retry-After` | The draft has changed shape between versions; the three-field form is the widely deployed one. |
| W11 | Real IP | "IP dari `RealIP`" + "Cuma percayai dari proxy yang dikenal" | chi `ClientIPFromXFF(TRUSTED_PROXIES…)` when configured, else TCP peer; chi `RealIP` (trusts headers from anyone) not used | `RealIP` would let any client pick its own IP and bypass per-IP limits. |
| W13 | `/admin` "dilindungi role admin" (RIZ-36) | Page + stats endpoint | The page is a data-less shell served to anyone; it signs in via `/v1/auth/login` (token in `sessionStorage`) and every number and action comes from admin-only endpoints (401/403) | The API authenticates with bearer tokens only (no cookie session to protect a page load); a shell without data leaks nothing. Strict CSP (`script-src 'self'`, no inline script) and text-only rendering guard the token. |
| W14 | Orders per status | "dari tabel rekap + query ringan dengan index" | `sales_summary` for sold/revenue (lags behind order.paid); a per-event `GROUP BY status` over `reservations` (by `idx_reservations_category_id`) ⋈ `orders` (unique `reservation_id`) for every status | `sales_summary` only covers PAID; other statuses need the order table. Bounded by one event and cached 1 s. |
| W15 | DLQ count | "RabbitMQ management API atau `QueueDeclarePassive`" | `mq.Client.QueueDepths` (passive declare, no message touched), 1 s timeout; broker down → `dlq.available=false` + warning | No new credentials/port for the management API. |
| W17 | "5.000 virtual user login" vs step 1 "export token ke file JSON" (RIZ-37) | Tokens minted by the seed | Seed inserts the buyers with one bcrypt hash (`COPY`) and issues their access tokens with the API's `TokenManager`; VUs start with a token | Login 5,000× would measure bcrypt cost 12, not the war; step 1 already prescribes exported tokens. |
| W18 | `http_req_failed{type:unexpected} < 1%` (RIZ-37) | Threshold syntax with a tag nobody sets | Per-endpoint `http.expectedStatuses` (reserve 201/403/409, checkout 201/409/410, join/status 200) so `http_req_failed` counts only unexpected answers; threshold `http_req_failed: rate<0.01` | k6 cannot tag a request after its response; expected statuses are k6's mechanism for exactly this. `SOLD_OUT` is a correct answer in a war. |
| W19 | 5,000 VUs from one IP vs per-IP limits (W12) | — | API trusts `X-Forwarded-For` only from loopback (`TRUSTED_PROXIES=127.0.0.1/32,::1/128`); each VU sends its own 10.x address | Default limits stay as they are and apply per buyer, as behind a real proxy. |
| W20 | Where the stack runs | "Jalanin k6 dan seluruh stack di laptop yang sama → … jujur soal keterbatasannya" | Separate Compose project `warticket-loadtest` (own ports, tmpfs Postgres) + API/worker/paysim as local processes; seed/verify refuse any DB but `warticket_loadtest` on loopback | Never the dev DB; no Dockerfile needed; paysim must reach the API's webhook (the dev container cannot, RIZ-36 finding). |
| W21 | Buyer seeing `SOLD_OUT` | not given | Keeps polling `SOLDOUT_GRACE` s (default 30) before leaving | Stock can return when a hold expires (D8); a client setting, not a business rule. |
| W22 | "terjual tepat 1.000" | step 3 lists 5 checks | 9 checks: the 5 + no category above quota, Redis = Postgres per category, nothing HELD/PENDING, no `PAID_AFTER_EXPIRY` | Without them "exactly" could hide paid-without-ticket or stuck holds (the no-Lua experiment shows why). |
| W23 | Threshold reserve p95 < 300 ms | "angka awal, sesuaikan" | Not changed. Full run on this laptop: p95 5,148 ms → threshold fails and is reported | Tuning and its measurements are RIZ-38; changing the target to pass is not allowed. |
| W24 | Categories | "1 kategori atau 2" | 2: VIP 200 + Festival 800 (`LT_CATEGORIES`); buyers pick in proportion to quota and fall back on `SOLD_OUT` | Exercises the per-category stock keys and the multi-category sold-out flag. |
| W25 | pprof "di port admin terpisah (jangan publik)" (RIZ-38) | — | `PPROF_ADDR`, default off; config accepts loopback `host:port` only; own `http.Server` + `ServeMux` (never the chi router); API and worker | "Not public" enforced by validation, not by convention; tests prove the API router answers 404 on `/debug/pprof/*`. |
| W26 | Baseline and variance | "Run baseline" | 3 baseline runs on unchanged `main` code; every claim is a median of ≥ 3 runs or a deterministic count | Reserve p95 varied 147–3,184 ms across identical runs on this laptop (k6 1.5 GB in a 4 GB VM → swap). |
| W27 | Hot-path evidence | "pilih berdasar data, bukan tebakan" | `pg_stat_statements` in the load-test Postgres, goroutine dumps (burst + every 3 s), server-side durations from the access log, 2-s timelines | `pg_stat_user_tables.idx_scan` was rejected as evidence: it also counts FK checks (found while measuring). |
| W28 | Fix 1: catalog cache stampede | candidate "Cache katalog, kurangi query di jalur panas" | `singleflight` per event in `catalog.Service.GetEventDetail`; load detached from the first caller (5 s bound), each caller gets its own slice | 4,374 → 1,142–1,262 `GetEventByID` per run (9/9 runs); data, TTL and API unchanged. |
| W29 | Fix 2: synchronized polling | not a listed candidate; found in the data | `retry_after` uniform in [⌈r/2⌉, r] (design D12), cap 10 s kept | Waves of ~4,000 polls every 10 s; status p95 8–20 ms (4/4) vs 27–475 ms (8/8); ablation run reproduces the waves. Trade-off: ~33 % more polls. |
| W30 | Pool sizes | candidate "pgxpool MaxConns dan Redis PoolSize" | Redis 200: not adopted (inconclusive). `DB_MAX_CONNS=30` kept in `loadtest/loadtest.env` only; application default stays 10 | Measured, not proven (Postgres-pool waiters 0 / 35 / 0 / 69 in the four runs with it); changing a production default without proof would be invented sizing. |
| W31 | `ADMIT_RATE` vs reservation latency | candidate | Not changed (50/s) and not measured in this issue | At 50/s the sale sold out in ~22–25 s and reservation p95 met the threshold in the final runs; varying the rate is a separate experiment, its effect is not claimed. |
| W32 | "Ulangi sampai threshold tercapai atau ketemu batas mesin" | — | Threshold met 3/3 in the final configuration; machine limit recorded (swap, single laptop) | Also met in 2/3 baseline runs, so not claimed as a tuning result. |
| W16 | Stats p95 < 50 ms measured where | AC3 | Integration test over HTTP against Testcontainers (computed and cached), plus during the RIZ-38 load test | The AC gives no environment; both are recorded. Result under the 5,000-VU war (RIZ-38): server-side p50 8 ms, **p95 65 ms** (`final-confirm`) and client p95 20 ms (`final-confirm-2`) — above 50 ms in one of two runs on the saturated laptop. |
| W12 | Load test vs per-IP limits | RIZ-37 runs 5,000 VUs from one machine | Decided in RIZ-37 and recorded there | Every VU shares one IP; the per-IP rules would stop the test. |

Details: [`docs/design/waiting-room.md`](../design/waiting-room.md) § 3 (D1–D11).

## RIZ-35 — W5-02 Rate limiting token bucket di Redis · ✅ Done (PR #31)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| 6th reservation within a minute (same user) → 429 + `Retry-After` | AC1 | `internal/ratelimit` (`token_bucket.lua`, `Limiter`, `Middleware`), rule `reservation` 5/1m per user mounted before `RequireAdmission` | `TestIntegrationBurstThenRefused` (5 allowed, 6th refused, retry 11–12 s); `TestIntegrationTwoInstancesShareTheLimit` (429 body `RATE_LIMITED`, `Retry-After`, `RateLimit-*`); e2e `TestRateLimit_ReservationPerUserJoinAndCatalogPerIP` (real API: 6th → 429, other user unaffected) | ✅ |
| Consistent with 2 API instances | AC2 | Buckets only in Redis; time from `redis.call('TIME')` | `TestIntegrationTwoInstancesShareTheLimit`: two servers with their own Redis pools, one user alternating → 5 in total; 40 parallel requests from 4 users over both → exactly 5 each | ✅ |
| Refill at the configured rate, tested with time | AC3 | Lua refill `elapsed × limit / window`, capped at limit, `PEXPIRE` until full + 1 s | `TestIntegrationRefillsAtTheRate`: one token back after `Retry-After`, full after a window, never above the limit after idling, steady load at 2× rate allowed ≈ burst + rate × time | ✅ |
| Key per user when logged in, else IP; per-IP rules | step 2, testing | `CallerKey`, `Rule.ByIP` | unit `TestCallerKey` (user, per-IP rule with a user, anonymous, spoofed headers ignored, unknown IP); e2e join and catalog from one IP share the bucket | ✅ |
| Trust `X-Forwarded-For` only from known proxies | pitfall | `TRUSTED_PROXIES` → chi `ClientIPFromXFF`; default TCP peer | `TestClientIPTrustsOnlyConfiguredProxies` (no proxies, untrusted peer, trusted chain, forged left entry); config validation of CIDRs | ✅ |
| Fail-open with ERROR log | step 5 | `Middleware` passes the request on Redis error | `TestMiddlewareFailsOpen` (unreachable Redis → 201 ×3, 3 ERROR lines, no IP in the log) | ✅ |
| Rules in one place | step 4 | `app.RateLimitRules(cfg)`, env `RATE_LIMIT_*` (`<requests>/<window>`, validated) | config tests (defaults = issue values, invalid formats, bounds) | ✅ |
| DoD: ADR-004 | DoD | [`docs/adr/004-rate-limiting.md`](../adr/004-rate-limiting.md) | file present | ✅ |
| W0–W5-01 unchanged | regression | e2e harness lifts the limits (one IP for every buyer) and states why; catalog `RegisterRoutes` takes read middlewares | `make test`, `make test-integration`, `make test-e2e` | ✅ |

## RIZ-36 — W5-03 Dashboard admin · ✅ Done (PR #32)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Stats JSON: Redis stock per category, `ZCARD queue:{event}`, HELD count, orders per status, DLQ count, latest discrepancy | step 1 | `internal/dashboard` (`Service.Compute`, sqlc `dashboarddb`, `waitingroom.Service.Info`, `stock.RedisStore`, `mq.Client.QueueDepths`) | `TestIntegrationStatsFromSeededData` (seeded Postgres + Redis: every field exact, other event not leaking, missing Redis key → warning, broker down/absent → still served); `TestIntegrationPeekThenReplay` (`QueueDepths` on real RabbitMQ, missing queue → error) | ✅ |
| Numbers move while the sale runs | AC1 | 2 s polling, 1 s cache | `TestIntegrationStatsCachedForOneSecondThenMove`; e2e `TestDashboard_StatsFollowTheSale` (hold → checkout → paid through the real API); dev demo with 80 buyers: stock 27 → 20 → 14, sold 18 → 25 → 27 across three polls; load test observation in RIZ-38 | ✅ (load-test observation pending RIZ-38) |
| Admin only (403 for users) | AC2 | `auth.RequireAuth` + `RequireRole(admin)` on stats; page has no data (W13) | integration (none → 401, user → 403), e2e (anonymous 401, user 403), unit (page/asset headers, CSP, no reflected query, no `innerHTML`/`eval` in the script) | ✅ |
| Stats p95 < 50 ms | AC3 | Redis cache `admin:stats:{event}` PX 1000; DB reads bounded by indexes | `TestIntegrationStatsLatency` (300 requests, `-race`): computed p50 3.23 ms / **p95 4.51 ms** / p99 5.51 ms; cached p50 0.83 ms / **p95 1.09 ms** | ✅ |
| Page with auto refresh; admin actions | step 2–3 | `/admin` (`html/template`, `admin.js` fetch polling 2 s): replay DLQ, reconcile (report / fix), set `ADMIT_RATE` via existing admin endpoints | dev run (screenshot), unit page tests | ✅ |
| Cache 1 s | step 4 | `CacheTTL = 1s`, `X-Cache` | `TestIntegrationStatsCachedForOneSecondThenMove` (HIT within TTL with identical body; PTTL ≤ 1 s; MISS with new values after) | ✅ |
| DoD: screenshot in README | DoD | `docs/assets/admin-dashboard.png`, README § Dashboard Admin | file present | ✅ |

## RIZ-37 — W5-04 Skrip load test k6 · ✅ Done (PR #33)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| One command each to seed, run, verify | AC1 | `make loadtest-seed` (fresh stack + event via admin API + buyers/tokens → `loadtest/data/`), `make loadtest-run` (k6 `loadtest/war.js`), `make loadtest-verify` (`cmd/loadtest verify`) | runs `smoke-100`, `dev-500`, `war-5000-a`, `experiment-no-lua` in `loadtest/results/` | ✅ |
| Runs to completion on a laptop (smaller VUs allowed) | AC2 | `per-vu-iterations`, 1 iteration per VU, all start together; `VUS`, `LT_USERS`, `LT_CATEGORIES` | `dev-500` (500 / 100): 100 sold, 9/9; `war-5000-a` (5,000 / 1,000): 5,000/5,000 iterations in 64.6 s, 1,000 reservations + checkouts, 0 % unexpected, verify 9/9 | ✅ (latency threshold fails, W23) |
| Verify exits ≠ 0 on oversell | AC3 | `Evaluate` (9 checks), exit 1 when any fails | unit `TestEvaluate` (oversell, undersold, lost key, double ticket, duplicate code, unpaid ticket, outbox, held, late payment); real: `experiment-no-lua` → 3 FAIL, exit 1; `smoke-100` (100 of 1,000) → 3 FAIL, exit 1 | ✅ |
| Flow join → poll (honour `retry_after`) → reserve → checkout (`Idempotency-Key` UUID) | step 2 | `war.js` | every run; 0 unexpected outcomes | ✅ |
| Metrics `reservation_success`, `sold_out`, `checkout_success`, `time_in_queue`; thresholds | step 2 | `war.js` custom metrics; thresholds W18/W23 | summaries in `loadtest/results/` | ✅ |
| `handleSummary` → `loadtest/results/` | step 4 | JSON + text per run | files present, no tokens | ✅ |
| Experiment without Lua shows oversell | testing | branch `experiment/riz-37-no-lua-oversell` (`EXPERIMENT_RESERVE_GETSET=1`: GET then SET), not merged | 1,604 reservations for 1,000 tickets; Postgres `CHECK` stops tickets at 1,000 but 604 paid orders get none (604 ERROR "refund required"); verify exit 1 | ✅ |
| DoD: `loadtest/README.md` with how to run and machine specs | DoD | [`loadtest/README.md`](../../loadtest/README.md) | file present | ✅ |

## RIZ-38 — W5-05 Load test, tuning & hasil di README · ✅ Done (PR #34)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| ≥ 3 runs in `loadtest/results/` | AC1 | 12 runs of 5,000 vs 1,000 (3 baseline, 8 with fixes/experiments, 1 ablation) | `loadtest/results/*.summary.json`, `.verify.json` | ✅ |
| ≥ 2 improvements with measured impact | AC2 | Fix 1 singleflight (W28), fix 2 spread `retry_after` (W29); pool sizes tried and reported as unproven (W30) | `GetEventByID` 4,374 → ~1,160; join p95 server median 2,173 → 691 ms; status p95 median 152 → 14 ms; unit `TestGetEventDetailConcurrentMissesShareOneLoad`, `…CancelledCallerDoesNotFailTheOthers`, `TestSpreadRetryAfter`, `TestWaitingViewSpreadsRetryAfter`; mutations S1–S3, J1–J3 | ✅ |
| README shows exactly 1,000 sold, reservation p95 & p99, error rate, throughput | AC3 | README § Hasil Load Test (before/after medians, verify output, k6 summary, lessons) + sentence in the first paragraph | file present | ✅ |
| No oversell in any run | AC4 | `make loadtest-verify` in every run | 12/12 RIZ-38 runs (and `war-5000-a`) pass 9/9 with exactly 1,000 PAID; the only oversell is the deliberate no-Lua experiment (RIZ-37) | ✅ |
| pprof on a separate, non-public port; CPU & heap during the test | step 2 | `PPROF_ADDR` (W25), `stack.sh profile`, `measure.sh` | `TestPprofOnlyOnItsOwnHandler`, `TestRunPprofServesOnAddrAndStops`, config tests (`:6060`, `0.0.0.0`, private IP, no port rejected); mutations P1–P3; `results/profiles/*.pprof` | ✅ |
| Dashboard observed during the load test (RIZ-36 AC1) | RIZ-36 | `tools/dashboard_watch.py` | `final-confirm.dashboard.txt`: stock 964 → 0, sold 0 → 1,000, `sold_out` at ~22 s | ✅ |
| DoD: one sentence of results in README's first paragraph | DoD | README line 8 | file present | ✅ |

## DoD standar (applies to every issue)

Merged to `main` by squash PR; relevant tests; lint clean, no `TODO` without an issue; docs updated when behaviour,
endpoints or how-to-run change; every AC checked. There is no CI yet (W6): the local gates are the evidence.

## RIZ-34 — W5-01 Waiting room virtual dengan token giliran · ✅ Done (PR #30)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| 1,000 users join → admitted at `ADMIT_RATE`, in join order | AC1, testing | `enter.lua` (sequence score, `ZADD NX`), `admit.lua` (`ZPOPMIN`, allowance from Redis time, capped at one second), worker `waitingroom.Admitter` every `QUEUE_ADMIT_INTERVAL` | `TestIntegrationThousandUsersAdmittedInJoinOrderAtAdmitRate`: 1,000 parallel joins → positions 1..1000 distinct; admitted in 5.07 s at 200/s over 51 runs, never above rate × elapsed; user who joined k-th admitted k-th for all 1,000. `TestIntegrationTwoAdmissionJobsShareTheRate`: 2 jobs, 298 in 3.02 s at 100/s | ✅ |
| Reservation without token / another user's token / expired token → 403 | AC2, testing | `waitingroom.RequireAdmission` on `POST /v1/reservations` (`QUEUE_TOKEN_REQUIRED`, `QUEUE_TOKEN_INVALID`, `QUEUE_TOKEN_EXPIRED`, `QUEUE_TOKEN_USED`); `EventGate` via `reservation.WithAdmissionCheck` | `TestIntegrationRequireAdmission` (missing, forged, another user's, expired → 403, handler never reached); e2e `TestWaitingRoom_ReservationNeedsTheUsersOwnLiveToken` (also token for another event, reuse after cancel) ; unit `TestTokenRejections` (other key, tampered, access token, no audience, `alg=none`) | ✅ |
| User joining twice keeps the first place | AC3, testing | early return on `ZRANK`, `ZADD NX`; admitted user gets the same admission back | `TestIntegrationJoiningTwiceKeepsThePlace` (3 re-joins stay at 2; admitted re-join same admission id; after use → back of the line); e2e `TestWaitingRoom_JoinStatusAndAdminSettings` | ✅ |
| Stock gone → queue stops, status `SOLD_OUT` | AC4 | Admitter: every category's Redis stock 0 → flag `queue:{event}:soldout` (TTL 3× interval), no admission | `TestIntegrationSoldOutStopsTheQueue` (10 waiting users → `SOLD_OUT` at their positions, no token; stock back → head admitted with a valid token); e2e `TestWaitingRoom_SoldOutStopsTheQueue` (quota 1, sold → late joiner sees `SOLD_OUT`) | ✅ |
| Status: token when admitted, else position + wait (`posisi / ADMIT_RATE`) + `retry_after` | step 3, pitfall | `Service.view`, `EstimatedWait`, `RetryAfter` (1 s near the head … 10 s far), `Retry-After` header, `Cache-Control: no-store` | `TestEstimatedWaitAndRetryAfter`; e2e checks `Retry-After` | ✅ |
| Token bound to user and event, exp 5 m | step 3–4, pitfall | `TokenSigner` (HS256, derived key, `aud`, `sub`, `event_id`, `jti`, `exp`) | `TestTokenRoundTrip`, `TestAdmissionTokenIsNotAnAccessToken`, `TestEventGate` | ✅ |
| Admin sets `ADMIT_RATE` per event | step 6 | `PUT /v1/admin/events/{id}/queue/admit-rate`, `GET /v1/admin/events/{id}/queue` (admin only, WARN log with `admin_id`); env default | e2e: user → 403, rate 0 → 422, admin → 200, override visible and applied | ✅ |
| No admission before the sale opens | design D9 | `Admitter.tickEvent` checks the sale window | `TestIntegrationNoAdmissionBeforeTheSaleOpens` | ✅ |
| W0–W4 behaviour unchanged | regression | Existing e2e buyers go through the queue (`env.admit`); service-level tests unchanged | `make test-e2e` (all W3/W4 scenarios incl. flash sale with chaos gateway), `make test-integration` | ✅ |
| DoD: waiting room flow diagram in README | DoD | README § Waiting Room (mermaid), `docs/design/waiting-room.md` (sequence diagram) | file present | ✅ |
