# W4 Requirements Traceability Matrix — Queue, Outbox, Retry & DLQ

Source of truth: Linear milestone **W4 · Queue, outbox, retry & DLQ** (project *War Tiket & Flash Sale (Go)*), read
directly through the Linear integration on 2026-12-16: the description of each of the seven issues (goal, steps,
acceptance criteria, testing, pitfalls, DoD), their relations, and the project document *"Aturan kerja & template
issue"* (DoD standar). At audit time every issue was in Backlog with no comments, attachments, or sub-issues.

Milestone goal (Linear): *"Selesai kalau worker dimatikan di tengah jalan lalu dinyalakan lagi, semua order tetap
terproses tanpa dobel."*

Delivery guarantee used throughout W4: **at-least-once delivery + idempotent consumers**. Nothing in W4 claims
exactly-once delivery.

Status legend: ✅ verified with test evidence · 🟡 implemented, evidence pending merge · ⬜ not started.

## Audit (2026-12-16, before RIZ-27)

Repository re-read: ADR-001/002, `reservation-flow.md`, `idempotency.md`, migrations 000001–000006 (the
`outbox_events` table already exists in 000002, unused so far), checkout, webhook, sweeper, reconcile, `internal/app`,
`cmd/*`, compose, Makefile, config (`AMQP_URL` already required), e2e harness. `main` = `fd7a3a9`, W3 complete.

| Issue | Goal | Acceptance criteria | Depends on | Output |
|---|---|---|---|---|
| RIZ-27 | W4-01 RabbitMQ setup: exchange & queues | compose + topology on start; test message visible in UI and consumed; reconnect after broker restart; ADR-003 | RIZ-26 | `internal/platform/mq`, `internal/messaging`, compose service, ADR-003, `docs/messaging.md` |
| RIZ-28 | W4-02 Outbox pattern: event in the same transaction | one `order.paid` row per PAID order; rollback after `Add` → no row; `Add` needs a tx by type | RIZ-27 | `outbox.Add(ctx, pgx.Tx, …)`, `internal/order/events.go`, `docs/events.md` |
| RIZ-29 | W4-03 Outbox relay | published < 1 s after commit; broker down 30 s → all sent later; 2 relays → no double send | RIZ-28 | relay in worker, migration (`attempts`, `last_error`) |
| RIZ-30 | W4-04 Consumer e-ticket + email | email with code + QR in Mailpit; same message 3× → tickets and email once; codes unique | RIZ-29 | `tickets`, `processed_messages`, Mailpit, `GET /v1/orders/{id}/tickets` |
| RIZ-31 | W4-05 Consumer sales report | summary = direct count after 100 paid orders; duplicates don't double | RIZ-30 | `sales_summary`, admin summary endpoint, `make verify-summary` |
| RIZ-32 | W4-06 Retry backoff & DLQ | Mailpit down → 3 retries with growing delay → DLQ; replay → email sent, no duplicate tickets; bad JSON → DLQ without retry; main queue keeps flowing | RIZ-31 | retry queues, DLQ admin peek/replay |
| RIZ-33 | W4-07 Resilience integration tests | 4 scenarios; passes 5× in a row; < 3 min | RIZ-32 | Testcontainers suite, README *Ketahanan* |

## Dependency graph (Linear `blocks` / `blocked by`)

```
RIZ-26 (W3-06) ─▶ RIZ-27 ─▶ RIZ-28 ─▶ RIZ-29 ─▶ RIZ-30 ─▶ RIZ-31 ─▶ RIZ-32 ─▶ RIZ-33 ─▶ RIZ-34 (W5)
```

A strict chain: issues are implemented in that order, one branch and one PR each. W5 is out of scope.

## Interpretations and conflicts (recorded before implementation)

| # | Topic | Linear text | Decision | Reason |
|---|---|---|---|---|
| C1 | "status CONFIRMED" (RIZ-30 step) | "update status order → CONFIRMED (atau catat waktu konfirmasi)" | Record `confirmed_at`; no new order status | Linear allows either. A new status would change the W3 state machine, the webhook transition table and `chk_orders_status`, which is outside W4. |
| C2 | Retry routing (RIZ-32) | retry queues with TTL and DLX "kembali ke exchange utama" | Retry queues dead-letter back to `orders` with routing key `requeue.<queue>`, bound only to the original queue | Re-publishing with `order.paid` would deliver a ticket retry to the confirm and report queues again. |
| C3 | Retry delays (RIZ-32) | 5 s / 30 s / 2 m | Defaults 5 s / 30 s / 2 m, configurable by env so tests run in seconds | Tests must not wait minutes; queue names derived from the delay. |
| C4 | Broker outage and the API | not specified | API connects to RabbitMQ in the background; checkout and webhooks never need the broker (outbox); RabbitMQ is not part of `/readyz` | Keeps W3 availability; the outbox absorbs outages (RIZ-29 AC2). |
| C5 | Which transitions emit `order.paid` (RIZ-28) | "order.paid" on payment | Only `PENDING_PAYMENT → PAID`; `PAID_AFTER_EXPIRY` / `REFUND_REQUIRED` emit nothing | Those orders have no stock and must not get tickets. |
| C6 | Where "tandai `email_sent_at`" lives and how one email is guaranteed (RIZ-30) | scope lists `tickets` and `processed_messages`; step 4 "tandai `email_sent_at`"; pitfall "pisahin bikin tiket dan kirim email" | Separate `ticket_emails` row per order (`email_sent_at`, `attempts`, `last_error`, lease `claimed_until`); email sent after the ticket commit under the lease | A per-order row lets exactly one consumer claim the send without holding a transaction open during SMTP. Email delivery is at-least-once (crash after SMTP accepted, before marking); a stable per-order `Message-ID` makes such a resend recognisable. |

## DoD standar (applies to every issue)

| Item | How it is verified |
|---|---|
| Merged into `main` through a PR, CI green | Squash-merge after local gates. The repo has **no GitHub Actions / required checks**, so local gates are the CI evidence. |
| Relevant tests (unit, integration, or load) | Per-issue rows below; integration tests use real PostgreSQL, Redis, RabbitMQ (Testcontainers) |
| Lint clean, no `TODO` without an issue number, no `nolint` | `golangci-lint run` (default, `integration`, `e2e` tags) + `grep` |
| Docs updated when behaviour, endpoints, or run steps change | Per-issue rows below |
| Every acceptance criterion checked | This matrix |

---

## RIZ-27 — W4-01 Setup RabbitMQ: exchange & queue · ✅ Done (PR #23, `5a438a9`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| RabbitMQ in compose with management UI (15672) and healthcheck | step 1, AC1 | `deploy/docker-compose.dev.yml` service `rabbitmq` (`rabbitmq:3.13.7-management-alpine`, user from `RABBITMQ_USER`, volume `rabbitmq_data`, `rabbitmq-diagnostics check_port_connectivity`) | `make compose-up` → `warticket-rabbitmq Healthy`; existing postgres/redis containers untouched (Up 8 h) | ✅ |
| Topology created at API/worker start | AC1, step 2 | `internal/messaging.Topology()` declared by `mq.Client.connect` on every (re)connect | Management API after `make run`/`make run-worker`: exchanges `orders` (topic), `orders.dlx` (direct); 8 queues; `TestIntegrationApplicationTopology` | ✅ |
| Exchange `orders` topic; queues `order.paid.confirm/.ticket/.report` bound to `order.paid`; each `x-dead-letter-exchange=orders.dlx` + own DLQ | step 2 | `internal/messaging/topology.go` (`x-dead-letter-routing-key` = queue name, DLQ `<queue>.dlq` bound on `orders.dlx`) | `TestTopologyGivesEveryWorkQueueItsOwnDeadLetterQueue` (unit); `TestIntegrationApplicationTopology` (fan-out to 3 queues; reject from ticket lands only in `order.paid.ticket.dlq`) | ✅ |
| `Publish(ctx, routingKey, msg)` with publisher confirms | step 3 | `mq.Client.Publish` / `PublishMessage`: confirm mode, `PublishWithDeferredConfirmWithContext` + `WaitContext`; nack → `ErrNotConfirmed` | `TestIntegrationPublishConsumeRoundTrip`, `TestIntegrationPublishFailureIsReportedAndClientRecovers` | ✅ |
| `Consume(queue, handler)` with `Qos(prefetch=20)`, manual Ack/Nack | step 3 | `mq.Client.Consume`: own channel, `Qos(20)`, autoAck off; nil → Ack, error → Nack(requeue=false) → DLQ, shutdown → Nack(requeue=true) | `TestIntegrationPrefetchBoundsUnacknowledged` (30 msgs, 20 in flight), `TestIntegrationHandlerErrorDeadLetters` (1 call, DLQ 1), `TestIntegrationShutdownRequeuesInFlightMessage` | ✅ |
| Reconnect with backoff via `NotifyClose` | step 3, AC3 | `mq.Client.Run`: `NotifyClose` on connection + publish channel, backoff 250 ms → 10 s with crypto jitter; consumers resubscribe | `TestIntegrationReconnectAfterBrokerRestart` (Stop/Start same port, publish + consume after); manual: `docker restart warticket-rabbitmq` → API and worker log "connection lost" → "connected", `make mq-ping` consumed after restart | ✅ |
| Envelope `id, type, occurred_at, payload, trace_id` | step 4 | `mq.Envelope` (JSON), `id` also AMQP `message_id` | `TestIntegrationPublishConsumeRoundTrip` (all fields round-trip) | ✅ |
| Test message visible in the UI and consumed by the worker | AC2 | `cmd/mqping` (`make mq-ping`) → `diagnostics.ping`; worker consumer logs `diagnostics ping consumed` | Manual run: `published and confirmed 8f75b0d6…`; worker log same `message_id`; management API `diagnostics.ping` publish 1 / deliver 1 / ack 1, 1 consumer | ✅ |
| ADR-003 RabbitMQ vs Kafka | AC4 | `docs/adr/003-rabbitmq-vs-kafka.md` | file present | ✅ |
| Pitfall: channel not thread-safe | pitfall | publish channel behind `pubMu`; one channel per consumer | `-race` on all tests | ✅ |
| Pitfall: avoid infinite requeue loop | pitfall | handler error → `Nack(requeue=false)` (DLQ), never `requeue=true` except on shutdown | `TestIntegrationHandlerErrorDeadLetters` (handler called exactly once) | ✅ |
| Integration test publish → consume with Testcontainers RabbitMQ | testing | `internal/testutil/rabbitmq.go` (`rabbitmq:3.13.7-management-alpine`, fixed host port) | `internal/platform/mq/mq_integration_test.go` (6 tests), `internal/messaging/topology_integration_test.go` | ✅ |
| DoD: topology diagram in `docs/` | DoD | `docs/messaging.md` (Mermaid diagram + table + client behaviour) | file present | ✅ |
| Security: AMQP URL (credentials) never logged | rule | `mq.redact` for dial errors; URL never passed to the logger | `TestRedactNeverLeaksTheURL`; manual run: 0 occurrences of credentials or `amqp://` in API/worker logs | ✅ |

## RIZ-28 — W4-02 Outbox pattern: event di transaksi yang sama · ✅ Done (PR #24, `78c7ce6`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| A PAID order always has exactly one `order.paid` row | AC1 | `PaymentWebhookService.transition`: `PENDING_PAYMENT → PAID` writes `order.paid` on the webhook transaction (after `processed_webhooks` dedup); migration `000007` `uq_outbox_events_order_event (aggregate_id, event_type) WHERE aggregate_type='order'` | `TestIntegrationPaidOrderHasExactlyOneOrderPaidEvent` (same event 5× + 10 different PAID events in parallel → 1 row); `TestIntegrationOutboxRefusesSecondOrderEventOfSameType` (second row → `ErrDuplicateEvent`, whole tx rolled back); `TestPaymentWebhookEventsPerTransition` (9 transitions × 3 deliveries) | ✅ |
| Forced rollback after `outbox.Add` → no outbox row (and no order) | AC2, testing | Event written inside `postgres.WithTx` with the order change | `TestIntegrationOutboxRollbackAfterAddLeavesNeitherOrderNorEvent` (row visible inside the tx, then forced error → 0 orders, 0 outbox rows, no payment intent; same checkout committed → order + 1 `order.created`); `TestIntegrationAddCommitsAndRollsBackWithTheTransaction`; unit `TestCheckoutEventWriteFailureRollsBackTheOrder`, `TestExpirySweeperEventWriteFailureExpiresNothing`, `TestPaymentWebhookEventWriteFailureAbortsDelivery` | ✅ |
| `outbox.Add` cannot be called without a transaction (by parameter type) | AC3 | `func Add(ctx, tx pgx.Tx, ev Event) error`; services hold an `outbox.Writer` with the same `pgx.Tx` parameter; nil tx → `ErrInvalidEvent` | Compile-time; `TestIntegrationAddAcceptsOnlyATransaction` (`*pgxpool.Pool` and `*pgxpool.Conn` are not `pgx.Tx`); `TestAddRefusesAMissingTransaction`; unit fake refuses writes outside a tx | ✅ |
| Step 1: event types + payloads in `internal/order/events.go` with `version: 1` | step | `CreatedEvent`, `PaidEvent`, `FailedEvent`, `ExpiredEvent`, `EventItem`, `EventVersion = 1` | `TestOrderPaidPayloadCarriesWhatConsumersNeed`, `TestSnapshotEventBuildersRefuseTheWrongState` | ✅ |
| Step 3: checkout writes `order.created` in the same `WithTx` | step | `CheckoutService.convertInTx` after `MarkReservationConverted`; a resumed order writes nothing | `TestCheckoutWritesOneOrderCreatedEventInTheTransaction` (resume → still 1); integration payload check | ✅ |
| Step 4: webhook writes `order.paid` with order_id, user_id, items, amount, user email | step | `LoadOrderSnapshot` (order + `users.email` + items with event/category names) on the tx | `TestIntegrationPaidOrderHasExactlyOneOrderPaidEvent` (payload: email, items with names, amount, payment_ref, paid_at) | ✅ |
| `order.failed`, `order.expired` written with their transitions | scope | webhook `PENDING_PAYMENT → FAILED`; `ExpirySweeper.SweepOnce` per expired order | `TestIntegrationFailedAndExpiredOrdersWriteTheirEvent`, `TestExpirySweeperWritesOrderExpiredPerExpiredOrder` | ✅ |
| C5: no `order.paid` for `PAID_AFTER_EXPIRY` / `REFUND_REQUIRED` | C5 | only the `PENDING_PAYMENT → PAID` branch writes `order.paid` | `TestIntegrationFailedAndExpiredOrdersWriteTheirEvent` (late payment → 0 `order.paid`), `TestPaymentWebhookQuotaRefundWritesNoEvent` | ✅ |
| Pitfall: no direct publish from handlers | pitfall | No AMQP call in checkout/webhook/sweeper; RabbitMQ only via the relay (W4-03) | code review: `internal/order` does not import `internal/platform/mq` | ✅ |
| Pitfall: payload must carry the data consumers need | pitfall | `order.paid` items include event/category names and unit price; email included | payload assertions above | ✅ |
| DoD: `docs/events.md` | DoD | `docs/events.md` (contract, 4 events, examples, delivery guarantee) | file present | ✅ |
| Migration up/down | DoD standar | `migrations/000007_outbox_order_events.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (7: duplicate refused → 6: rules gone, rows kept → 7 → 0 → latest) | ✅ |
| sqlc regenerated without unintended diff | rule | new package `internal/outbox/db` (`outboxdb`); `internal/order/db/orders.sql.go` gains the two snapshot queries | `sqlc generate` → only those files change | ✅ |

## RIZ-29 — W4-03 Outbox relay: Postgres → RabbitMQ · ✅ Done (PR #25, `9f95261`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Event reaches RabbitMQ < 1 s after commit (normal conditions) | AC1 | `outbox.Relay.Run`: poll `OUTBOX_POLL_INTERVAL` 500 ms, immediately again after a full batch | `TestIntegrationRelayPublishesWithinOneSecondOfCommit` (5 events, worst commit→consume 521 ms); dev: `published_at - created_at` = 368 ms | ✅ |
| RabbitMQ down 30 s → every pending event eventually sent | AC2 | Relay claims nothing while the client is disconnected; commits keep succeeding; mq client reconnects | `TestIntegrationRelayDeliversBacklogAfterThirtySecondOutage` (broker stopped 30 s, 50 events committed meanwhile and still pending, all 70 delivered after restart) | ✅ |
| Two relays → no event sent twice by the relay | AC3 | `ClaimUnpublishedEvents … FOR UPDATE SKIP LOCKED`; mark published in the same tx | `TestIntegrationTwoRelaysPublishEveryEventExactlyOnce` (two processes' clients, 500 events → queue holds exactly 500, each ID once, split 240/260); `TestIntegrationRelaySkipsRowsLockedByAnotherRelay` (deterministic: 4 locked rows skipped, 6 sent) | ✅ |
| Testing: 500 events, 2 parallel relays, all sent and `published_at` set | testing | — | same test: `published_at IS NULL` count reaches 0 | ✅ |
| Steps 1–3: claim batch, publish (routing key = `event_type`, message id = outbox id), confirm, set `published_at` | steps | `RelayOnce`, `envelopeOf` (`mq.Envelope{ID: outbox id}`), `mq.Client.Publish` waits for the confirm | `TestEnvelopeOfUsesTheRowIDAsMessageID`; drain check: envelope `id` = AMQP `message_id` = outbox id | ✅ |
| Step 4: failed publish → no update; `attempts` + `last_error` | step | migration `000008` (`attempts`, `last_error`, `CHECK attempts >= 0`); first failure stops the batch | `TestIntegrationRelayRecordsFailureAndRetries` (row 2 fails → attempts 1, last_error; row 3 untouched; next poll sends both) | ✅ |
| Step 5 (optional): `LISTEN/NOTIFY` | optional | Not implemented: 500 ms polling meets AC1; recorded in ADR-003 §4.1 and `docs/messaging.md` | — | ➖ optional |
| Step 6: delete rows published > 7 days ago | step | `Relay.Cleanup` (batches of 1000, `idx_outbox_events_published_at`), every `OUTBOX_CLEANUP_INTERVAL` | `TestIntegrationRelayCleanupDeletesOnlyOldPublishedRows` (8-day published row deleted; 6-day, unpublished and old-unpublished kept) | ✅ |
| Scope: batch 100, poll 500 ms (configurable), pending-count metric | scope | `OUTBOX_*` config (validated); `outbox backlog` log every 30 s, WARN when the oldest row > 1 min | `TestRelayConfigDefaults`, config tests; `TestIntegrationRelayBacklog` | ✅ |
| Out: CDC with Debezium mentioned as an alternative in the ADR | scope | ADR-003 §4.1 | doc | ✅ |
| Pitfall: long transaction holds outbox locks | pitfall | batch ≤ 1000 (default 100); first failure stops the batch; nothing claimed while disconnected; every DB statement bounded by 10 s | `TestIntegrationRelayIdlesWhileDisconnected`; mutation finding below | ✅ |
| Pitfall: outbox ≠ exactly-once | pitfall | Documented at-least-once in `docs/messaging.md`, `docs/events.md`, `relay.go` doc; consumers dedupe (W4-04) | — | ✅ |
| Shutdown mid-batch keeps bookkeeping | robustness | DB statements use `context.WithoutCancel` + per-statement timeout | `TestIntegrationRelayShutdownMidBatchKeepsBookkeeping` | ✅ |
| Migration up/down | DoD standar | `migrations/000008_outbox_relay.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (8→7 drops columns, keeps row → 8 defaults) | ✅ |

## RIZ-30 — W4-04 Consumer order.paid: konfirmasi order & e-tiket · ✅ Done (PR #26, `0917809`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Pay 1 order → email in Mailpit UI with ticket codes and QR | AC1 | Worker consumes `order.paid.ticket` (`ticket.Issuer`) → tickets, then `SMTPMailer` (go-mail v0.8.1) sends HTML + text with each QR inline and attached | Dev run: register → reserve 2 → checkout → paysim pay → **1 email in Mailpit 0.6 s after pay**, 2 codes, 2 inline + 2 attached QR (`docs/images/mailpit-eticket.png`, README § E-tiket); `TestIntegrationSameMessageThreeTimesIssuesTicketsAndEmailOnce` checks codes in HTML and text, 3 inline + 3 `image/png` attachments, escaping, Message-ID | ✅ |
| Same `order.paid` 3× → tickets once, email once | AC2, testing | `processed_messages` in the ticket transaction; `uq_tickets_order_seq` + `ON CONFLICT DO NOTHING`; `ticket_emails` lease + `email_sent_at` | `TestIntegrationSameMessageThreeTimesIssuesTicketsAndEmailOnce` (3 tickets, 1 processed row, 1 email, attempts 1); `TestIntegrationDuplicateDeliveriesThroughRabbitMQ` (same message published 3× to the real topology: 3 acks per consumer, 2 tickets, 1 email, 1 confirmation, queues and DLQs empty); `TestIntegrationConcurrentDuplicatesIssueOnce` (8 parallel); `TestIntegrationDifferentMessageSameOrderAddsNoTickets`; `TestIntegrationDuplicateMessageStopsAtProcessedMessages` | ✅ |
| Ticket codes globally unique (DB constraint) | AC3 | `uq_tickets_code`, `chk_tickets_code_format`; code collision → transaction retried with new codes (3×) | `TestIntegrationTicketCodeIsGloballyUnique` (code reused in another order → `uq_tickets_code` violation; malformed → check violation) | ✅ |
| Code generator: length, characters, no collision in 100,000 | testing | `ticket.NewCode`: 10 bytes `crypto/rand` → 16 base32 chars | `TestNewCodeIsSixteenBase32CharsWithoutCollisions`, `TestNewCodeUsesTheWholeAlphabet` | ✅ |
| Step 1: Mailpit in compose (SMTP 1025, UI 8025) | step | `deploy/docker-compose.dev.yml` `mailpit` (`axllent/mailpit:v1.35.1`, healthcheck `mailpit readyz`) | `make compose-up` → `warticket-mailpit Healthy`; other containers untouched | ✅ |
| Step 2: `processed_messages` insert `ON CONFLICT DO NOTHING`, conflict → ack | step | `MarkMessageProcessed` (`:execrows`); 0 rows → skip ticket work, ack | tests above | ✅ |
| Step 3: tickets per qty, `crypto/rand` base32, QR via `skip2/go-qrcode` | step | `issueInTx`, `NewCode`, `NewQRPNG` (256 px, content `WARTICKET:<code>`) | `TestNewQRPNGIsADecodablePNG` | ✅ |
| Step 4: commit, then email (`html/template`) with codes + QR attachment; mark `email_sent_at` | step, pitfalls | `sendEmail` after commit; `ticket_emails` (C6); `html/template` escaping, `cid:` as `template.URL` | `TestRenderEmailListsCodesAndEscapesNames`, `TestBuildMessageEmbedsAndAttachesEachQR`; `TestIntegrationFailedEmailIsRetriedWithoutNewTickets` (SMTP 451 → tickets kept, attempts 1 + last_error, lease released; redelivery sends once) | ✅ |
| Step 5: `order.paid.confirm` → confirmation time | step, C1 | `ticket.Confirmer`; migration `000009` `orders.confirmed_at`; `ConfirmPaidOrder … WHERE status='PAID' AND confirmed_at IS NULL` | `TestIntegrationConfirmerRecordsConfirmationOnce` (3× + another message → confirmed_at unchanged; FAILED order → error, not confirmed) | ✅ |
| Step 6: `GET /v1/orders/{id}/tickets` | step | `ticket.Handler` + `ticket.Reader`; JWT; owner only (404 otherwise, no enumeration) | `TestListTickets*` (401/400/404/500/200), `TestIntegrationReaderShowsOnlyTheBuyersTickets`, e2e `TestTickets_OwnerOnly` | ✅ |
| Pitfall: `math/rand` | pitfall | `crypto/rand` only | code review; generator tests | ✅ |
| Pitfall: email inside the DB transaction | pitfall | email strictly after commit | `TestIntegrationFailedEmailIsRetriedWithoutNewTickets` | ✅ |
| Pitfall: email failure → Nack → duplicate tickets | pitfall | ticket step idempotent, email step retryable | same test; mutation B | ✅ |
| Invalid / non-PAID messages | robustness | `ErrInvalidMessage`, `ErrOrderNotPaid` → `Nack(requeue=false)` → DLQ (retry in W4-06) | `TestDecodePaidRejectsBadMessages` (12 cases), `TestIntegrationOrderNotPaidIsRejected` (no rows left; user mismatch rejected) | ✅ |
| Producer/consumer contract | robustness | consumer-side `paidEvent` decoded from JSON | `TestDecodePaidReadsTheProducersEvent` (marshals `order.PaidEvent`) | ✅ |
| DoD: screenshot in README | DoD | `docs/images/mailpit-eticket.png` | README § E-tiket & Email | ✅ |
| Migration up/down | DoD standar | `migrations/000009_tickets.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (9 → 8 drops tables/column, orders kept → 9) | ✅ |

## RIZ-31 — W4-05 Consumer rekap penjualan per event · ✅ Done (PR #27, `d8fba1c`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Summary equals a direct count over orders after 100 paid orders | AC1 | `report.Reporter` on `order.paid.report`; `report.Store.Compare` (`CompareSummaryWithOrders`: direct count over `PAID` orders FULL OUTER JOIN `sales_summary`) | `TestIntegrationHundredPaidOrdersThroughThePipelineMatchTheOrders`: 100 PAID (+5 FAILED) orders → real outbox → relay → RabbitMQ → consumer; 0 mismatches over 3 rows, totals 100 orders / 256 tickets / Rp52.700.000. Dev: `make verify-summary` → `OK` | ✅ |
| Duplicate messages do not double the numbers | AC2, testing | `processed_messages` + increment in one transaction | Same test publishes every message a second time (200 deliveries → 100 processed); `TestIntegrationDuplicateMessagesAddOnce` (10 parallel + 3 sequential deliveries → 3 tickets, 1 order) | ✅ |
| Step 1: `sales_summary` migration | step | `migrations/000010_sales_summary.{up,down}.sql` (PK `event_id, category_id`, non-negative CHECK); backfill of PAID orders without an `order.paid` row | `TestIntegrationMigrationsRollBackAndReapply` (10 → 9 drops; 9 → 10 backfills only the legacy order: 2 / 200 / 1) | ✅ |
| Step 2: dedupe then `INSERT … ON CONFLICT DO UPDATE` increment | step, pitfall | `AddSale`; items summed per (event, category) first | `TestDecodePaidAndSales`; mutations A–C | ✅ |
| Step 3: admin endpoint reads the read model | step, pitfall | `GET /v1/admin/events/{id}/summary` (JWT + `RequireRole(admin)`), categories without sales show 0 | `TestSummaryHandler` (200/400/404/500), e2e `TestSalesSummary_AdminOnly` (admin 200, user 403, no token 401, unknown 404) | ✅ |
| Step 4: `make verify-summary` | step | `cmd/verifysummary` → `report.Store.Compare`; exit 0 OK, 1 mismatch (table), 2 error | `TestIntegrationCompareFindsDrift` (missing order and phantom row both reported), `TestPrint`; dev run `OK … (1 event/category rows)` | ✅ |
| Invalid messages | robustness | `ErrInvalidMessage` → DLQ (retry in W4-06) | `TestDecodePaidRejectsBadMessages` (10 cases incl. revenue overflow guard) | ✅ |

## RIZ-32 — W4-06 Retry dengan exponential backoff, DLQ & replay · ✅ Done (PR #28, `db07f0c`)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Mailpit down → e-ticket retried 3× with growing gaps, then DLQ | AC1 | `mq.RetryPolicy` in `Client.handle`: copy to `<queue>.retry.<delay>` (per-message TTL, confirm) then ack; after `len(Delays)` retries → `<queue>.dlq` with `x-retry-count`, `x-last-error`, `x-dead-letter-reason`, `x-dead-lettered-at` | `TestIntegrationMailpitDownRetriesThenReplaySendsOnce` (Mailpit container stopped; 4 attempts, gaps 516 ms / 810 ms / 1.61 s for 400/800/1600 ms; DLQ reason `retries-exhausted`, error `smtp…`; 2 tickets, `ticket_emails.attempts` 4); `TestIntegrationRetriesWithGrowingDelaysThenDeadLetters` (303 ms / 602 ms / 1.203 s) | ✅ |
| Mailpit back + replay → email sent, no duplicate tickets | AC2 | `POST /v1/admin/dlq/{queue}/replay` → `mq.Client.Replay` (same message id, retry count reset, `x-replay-count`, publish confirmed before ack); consumers idempotent | Same test: replay → 1 email, 2 tickets, `email_sent_at` set; a second replay of the same message → still 1 email, 2 tickets; DLQ 0, outbox pending 0 | ✅ |
| Broken JSON → DLQ without retry | AC3, step 1 | `mq.ErrPermanent` / `mq.Permanent`; `ticket.ErrInvalidMessage`, `ticket.ErrOrderNotPaid`, `report.ErrInvalidMessage` wrap it | `TestIntegrationPoisonMessageIsDeadLetteredAndOthersFlow` (1 attempt, reason `permanent`, in ticket and confirm DLQs); `TestIntegrationPermanentErrorSkipsRetries`; `TestDecide` | ✅ |
| Main queue does not stall on bad messages | AC4 | Failures are acked after the copy is confirmed; never `Nack(requeue=true)` | Poison + 20 orders → 20 emails, 20 confirmations; `TestIntegrationFailingMessagesDoNotBlockTheQueue` (50 messages handled while one waits 2 s for its retry) | ✅ |
| Step 2: retry queues `.retry.5s/.30s/.2m`, TTL, DLX back to the main exchange | step 2, C2, C3 | `messaging.Topology(delays)`: delay queue per (queue, delay), `x-message-ttl = delay + delay/5`, DLX `orders` key `requeue.<queue>` bound only to `<queue>`; `MQ_RETRY_DELAYS` (default `5s,30s,2m`, validated) | `TestTopologyDeclaresADelayQueuePerQueueAndDelay`, `TestFormatDelay`, config `TestParse` (7 new cases) | ✅ |
| Step 3: `x-retry-count`, `x-last-error` headers | step 3 | `mq` header constants; `x-death` bookkeeping dropped from copies; error truncated to 512 B valid UTF-8 | `TestRetryCountReadsBrokerIntegerTypes`, `TestCarryHeadersDropsBrokerBookkeeping`, `TestTruncateErrorKeepsValidUTF8`; integration header asserts | ✅ |
| Step 5: peek (no removal) and replay | step 5 | `mq.Client.Peek` (unacked `basic.get`, channel closed → requeued in place); `internal/dlq` handler, admin only, `{queue}` limited to work queues | `TestIntegrationPeekThenReplay`, `TestPeekShowsWhyEachMessageFailed`, `TestReplayMovesBackToTheOriginalQueueOnly`, `TestDLQErrors` (404/400/503/500), e2e `TestDeadLetterEndpoints_AdminOnly` (401/403/503/404) | ✅ |
| Step 6: retry WARN, DLQ ERROR | step 6 | `message scheduled for retry` (WARN), `message moved to the dead-letter queue` (ERROR), `dead-letter queue replayed` (WARN, `admin_id`) | Code review; log lines seen in integration runs | ✅ |
| Pitfall: jitter | pitfall | Uniform `[0, delay/5]` via crypto/rand; injectable for tests and clamped | `TestJitterIsClampedToAFifthOfTheDelay`, `TestIntegrationRetryWaitsForTheJitterToo` | ✅ |
| No message lost on the way to retry/DLQ | reliability | Copies published `mandatory`; `ErrUnroutable` (basic.return before ack) → original `Nack` to `orders.dlx` | `TestIntegrationUnroutableRetryFallsBackToTheDeadLetterExchange`, `TestIntegrationMandatoryPublishReportsUnroutable` | ✅ |
| Retries durable; concurrent consumers and replays safe | reliability | Durable delay queues, persistent messages; `basic.get` gives each message to one replay; replay run id stops re-taking a returned message | `TestIntegrationPendingRetrySurvivesConsumerAndBrokerRestart`, `TestIntegrationCompetingConsumersRetryEachMessageOnce` (2 consumers, 100 msgs, each handled exactly twice), `TestIntegrationConcurrentReplaysMoveEachMessageOnce` (200 msgs, split 100/100), `TestIntegrationReplayOfAStillFailingMessageDoesNotLoop` | ✅ |
| DoD: retry/DLQ flow diagram in `docs/` | DoD | `docs/messaging.md` § Retry & DLQ (mermaid + lifecycle + runbook), ADR-003 §4.2 | file present | ✅ |

## RIZ-33 — W4-07 Integration test ketahanan queue & worker · ✅ Done (PR #29)

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Helper start/stop worker via `context.CancelFunc` | step 1 | `test/resilience`: `startWorker` runs its own `app.NewMQClient` + `client.Run` + `app.RunWorker` (the `cmd/worker` wiring); `stop` cancels and waits | Used by every scenario; worker restart in scenario 1 | ✅ |
| 200 PAID orders, worker cancelled after ~50 messages, started again → all have tickets, none doubled | step 2a | Real outbox → relay → consumers | `TestResilienceWorkerStoppedMidwayAndRestarted`: stopped after 50/200 ticket messages; 200 orders, 399 tickets = Σqty, 0 orders with a wrong ticket count, 200 emails (200 distinct) | ✅ |
| RabbitMQ restarted mid-relay → every event eventually delivered | step 2b | Container stopped/started (`RabbitMQEnv.Stop/Start`, fixed host port); 50 orders paid while it is down | `TestResilienceBrokerRestartDuringRelay`: 68–103 events pending while down; 150 orders, 298 tickets, 150 emails | ✅ |
| Duplicate `order.paid` published by hand → tickets and summary not doubled | step 2c | Every outbox `order.paid` envelope (same id/body) published 3× more | `TestResilienceManualDuplicatesChangeNothing`: tickets, emails, `processed_messages` unchanged; summary = direct count | ✅ |
| Broken message → DLQ, others keep flowing | step 2d | Truncated JSON between 2×10 orders | `TestResiliencePoisonMessageGoesToTheDeadLetterQueue`: in all 3 DLQs, reason `permanent`, retry count 0; 20 orders settled | ✅ |
| Final assertion: tickets = qty of PAID orders, summary = direct count, outbox pending = 0 | step 3 | `assertSettled` (polled with a 90 s limit) also checks per-order ticket count, confirmation, email, `processed_messages` per consumer, work + delay queues empty | All 4 scenarios | ✅ |
| All scenarios pass 5× in a row | AC1 | `make test-resilience` (`-race`) run 5× consecutively | 5/5 ok, 0 DATA RACE (see log: earlier rounds broken by container start, fixed in testutil) | ✅ |
| Suite < 3 minutes | AC2 | Short retry delays/lease/poll in the suite's config | 82–115 s per run (wall, incl. containers) | ✅ |
| DoD: README "Ketahanan" links to the test | DoD | README § Ketahanan + `make test-resilience` row | file present | ✅ |
| Finding: lease of a crashed worker lost the email | reliability (W4-04 gap) | `ticket.ErrEmailInProgress` (transient → retry) instead of ack when the lease is held and the email unsent; config rejects `TICKET_EMAIL_LEASE` ≥ Σ`MQ_RETRY_DELAYS` | `TestIntegrationEmailLeaseOfACrashedWorkerIsRetriedNotLost`, `TestIntegrationConcurrentDuplicatesIssueOnce` (busy deliveries re-handled → still 1 email), config `TestParse` | ✅ |
