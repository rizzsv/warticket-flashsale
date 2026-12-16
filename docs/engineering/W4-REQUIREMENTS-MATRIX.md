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

## RIZ-29 — W4-03 Outbox relay: Postgres → RabbitMQ · 🟡 implemented

| Requirement | Acceptance criterion | Implementation | Test evidence | Status |
|---|---|---|---|---|
| Event reaches RabbitMQ < 1 s after commit (normal conditions) | AC1 | `outbox.Relay.Run`: poll `OUTBOX_POLL_INTERVAL` 500 ms, immediately again after a full batch | `TestIntegrationRelayPublishesWithinOneSecondOfCommit` (5 events, worst commit→consume 521 ms); dev: `published_at - created_at` = 368 ms | 🟡 |
| RabbitMQ down 30 s → every pending event eventually sent | AC2 | Relay claims nothing while the client is disconnected; commits keep succeeding; mq client reconnects | `TestIntegrationRelayDeliversBacklogAfterThirtySecondOutage` (broker stopped 30 s, 50 events committed meanwhile and still pending, all 70 delivered after restart) | 🟡 |
| Two relays → no event sent twice by the relay | AC3 | `ClaimUnpublishedEvents … FOR UPDATE SKIP LOCKED`; mark published in the same tx | `TestIntegrationTwoRelaysPublishEveryEventExactlyOnce` (two processes' clients, 500 events → queue holds exactly 500, each ID once, split 240/260); `TestIntegrationRelaySkipsRowsLockedByAnotherRelay` (deterministic: 4 locked rows skipped, 6 sent) | 🟡 |
| Testing: 500 events, 2 parallel relays, all sent and `published_at` set | testing | — | same test: `published_at IS NULL` count reaches 0 | 🟡 |
| Steps 1–3: claim batch, publish (routing key = `event_type`, message id = outbox id), confirm, set `published_at` | steps | `RelayOnce`, `envelopeOf` (`mq.Envelope{ID: outbox id}`), `mq.Client.Publish` waits for the confirm | `TestEnvelopeOfUsesTheRowIDAsMessageID`; drain check: envelope `id` = AMQP `message_id` = outbox id | 🟡 |
| Step 4: failed publish → no update; `attempts` + `last_error` | step | migration `000008` (`attempts`, `last_error`, `CHECK attempts >= 0`); first failure stops the batch | `TestIntegrationRelayRecordsFailureAndRetries` (row 2 fails → attempts 1, last_error; row 3 untouched; next poll sends both) | 🟡 |
| Step 5 (optional): `LISTEN/NOTIFY` | optional | Not implemented: 500 ms polling meets AC1; recorded in ADR-003 §4.1 and `docs/messaging.md` | — | ➖ optional |
| Step 6: delete rows published > 7 days ago | step | `Relay.Cleanup` (batches of 1000, `idx_outbox_events_published_at`), every `OUTBOX_CLEANUP_INTERVAL` | `TestIntegrationRelayCleanupDeletesOnlyOldPublishedRows` (8-day published row deleted; 6-day, unpublished and old-unpublished kept) | 🟡 |
| Scope: batch 100, poll 500 ms (configurable), pending-count metric | scope | `OUTBOX_*` config (validated); `outbox backlog` log every 30 s, WARN when the oldest row > 1 min | `TestRelayConfigDefaults`, config tests; `TestIntegrationRelayBacklog` | 🟡 |
| Out: CDC with Debezium mentioned as an alternative in the ADR | scope | ADR-003 §4.1 | doc | 🟡 |
| Pitfall: long transaction holds outbox locks | pitfall | batch ≤ 1000 (default 100); first failure stops the batch; nothing claimed while disconnected; every DB statement bounded by 10 s | `TestIntegrationRelayIdlesWhileDisconnected`; mutation finding below | 🟡 |
| Pitfall: outbox ≠ exactly-once | pitfall | Documented at-least-once in `docs/messaging.md`, `docs/events.md`, `relay.go` doc; consumers dedupe (W4-04) | — | 🟡 |
| Shutdown mid-batch keeps bookkeeping | robustness | DB statements use `context.WithoutCancel` + per-statement timeout | `TestIntegrationRelayShutdownMidBatchKeepsBookkeeping` | 🟡 |
| Migration up/down | DoD standar | `migrations/000008_outbox_relay.{up,down}.sql` | `TestIntegrationMigrationsRollBackAndReapply` (8→7 drops columns, keeps row → 8 defaults) | 🟡 |
