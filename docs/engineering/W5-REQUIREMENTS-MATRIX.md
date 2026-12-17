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

Details: [`docs/design/waiting-room.md`](../design/waiting-room.md) § 3 (D1–D11).

## DoD standar (applies to every issue)

Merged to `main` by squash PR; relevant tests; lint clean, no `TODO` without an issue; docs updated when behaviour,
endpoints or how-to-run change; every AC checked. There is no CI yet (W6): the local gates are the evidence.

## RIZ-34 — W5-01 Waiting room virtual dengan token giliran · 🟡 implemented (PR pending)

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
