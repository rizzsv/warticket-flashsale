# W4 Execution Log — Queue, Outbox, Retry & DLQ

Catatan eksekusi milestone W4 (`RIZ-27` … `RIZ-33`). Diperbarui setiap issue selesai. Matriks requirement:
[`W4-REQUIREMENTS-MATRIX.md`](W4-REQUIREMENTS-MATRIX.md).

## Status milestone

| Issue | Judul | Status |
|---|---|---|
| RIZ-27 | W4-01 Setup RabbitMQ: exchange & queue | ✅ Done (PR #23, merge `5a438a9`) |
| RIZ-28 | W4-02 Outbox pattern | 🟡 In Progress |
| RIZ-29 | W4-03 Outbox relay | ⬜ Backlog |
| RIZ-30 | W4-04 Consumer e-tiket + email | ⬜ Backlog |
| RIZ-31 | W4-05 Consumer rekap penjualan | ⬜ Backlog |
| RIZ-32 | W4-06 Retry backoff & DLQ | ⬜ Backlog |
| RIZ-33 | W4-07 Integration test ketahanan | ⬜ Backlog |

---

## RIZ-27 — W4-01 Setup RabbitMQ: exchange & queue

- **Branch:** `rizqsyafriano/riz-27-w4-01-setup-rabbitmq-exchange-queue` (dari `main` `fd7a3a9`)
- **Linear:** Backlog → In Progress → Done (2026-12-16), PR #23 di-merge squash `5a438a9` (tree = head PR `5f4e79c`)
- **Dependensi baru:** `github.com/rabbitmq/amqp091-go v1.10.0`, `github.com/testcontainers/testcontainers-go/modules/rabbitmq v0.45.0`
- **Keputusan:** [ADR-003](../adr/003-rabbitmq-vs-kafka.md); topologi [`docs/messaging.md`](../messaging.md)

### File

| File | Keterangan |
|---|---|
| `internal/platform/mq/mq.go` | `Client`: koneksi diawasi (`Run`), deklarasi topologi tiap connect, publisher confirms, reconnect backoff + jitter, URL tidak pernah dicatat |
| `internal/platform/mq/consumer.go` | `Consume`: channel per consumer, prefetch 20, manual ack; error → DLQ; shutdown → requeue |
| `internal/platform/mq/topology.go` | Tipe `Topology`/`Exchange`/`Queue`/`Binding` + deklarasi durable |
| `internal/messaging/topology.go` | Nama exchange/antrean/routing key aplikasi + `Topology()` |
| `internal/app/app.go` | `Deps.MQ`, `NewMQClient`; worker mengonsumsi `diagnostics.ping` |
| `cmd/api/main.go`, `cmd/worker/main.go` | Menjalankan `mq.Client.Run` di latar belakang; shutdown menunggu klien selesai |
| `cmd/mqping/main.go`, `Makefile` (`mq-ping`, `build`) | Pesan uji end-to-end |
| `internal/testutil/rabbitmq.go` | Testcontainers RabbitMQ dengan port host tetap (untuk uji restart) |
| `deploy/docker-compose.dev.yml`, `.env.example` | Service `rabbitmq`, volume `rabbitmq_data`, user `warticket` |
| `docs/adr/003-rabbitmq-vs-kafka.md`, `docs/messaging.md`, `README.md` | Dokumentasi |

### Verifikasi manual (lingkungan dev)

1. `make compose-up`: `warticket-rabbitmq` **Healthy**; `warticket-postgres`/`warticket-redis` tetap berjalan (tidak
   dibuat ulang, data tidak tersentuh).
2. Database dev ada di versi migrasi 3 (tertinggal dari `main`). Migrasi **up** 4→6 diterapkan (aditif, tidak ada
   down, tidak ada reset); data `users` (7) dan `events` (2) tetap.
3. `bin/api` + `bin/worker`: keduanya mencatat `rabbitmq connected`; worker `rabbitmq consumer started
   queue=diagnostics.ping prefetch=20`. Management API: `orders` (topic), `orders.dlx` (direct), 8 antrean.
4. `make mq-ping` → `published and confirmed 8f75b0d6…`; worker `diagnostics ping consumed message_id=8f75b0d6…`;
   statistik antrean: publish 1, deliver 1, ack 1.
5. `docker restart warticket-rabbitmq`: API & worker mencatat `rabbitmq connection lost` (`CONNECTION_FORCED`) lalu
   `rabbitmq connected`; `make mq-ping` kedua dikonsumsi; kedua proses tetap hidup.
6. Log API/worker: 0 kemunculan kredensial atau `amqp://`, 0 baris `ERROR`; SIGTERM → `worker shutdown complete`.

### Bug yang ditemukan saat pengujian

- `TestIntegrationPublishFailureIsReportedAndClientRecovers` gagal pada percobaan pertama: setelah broker menutup
  channel publish (publish ke exchange yang tidak ada), `Publish` berikutnya sempat memakai channel yang sudah
  tertutup sebelum `Run` memproses notifikasi `NotifyClose` (`504 channel/connection is not open`). Perbaikan:
  `wait` dan `Connected` memeriksa `IsClosed()`, dan koneksi basi dilepas lewat `drop(expected)` yang hanya
  menutup koneksi yang sama (tidak pernah koneksi baru).
- `make test-integration` penuh (semua paket paralel) gagal di dua paket RabbitMQ, padahal tiap paket lulus sendiri:
  broker belum siap dalam batas default modul (60 s) dan batas `TestMain` (2 menit) karena ~20 paket menyalakan
  container bersamaan. Ini masalah batas waktu boot, bukan perilaku klien. Perbaikan: `StartRabbitMQ` memakai
  batas siap 4 menit, `TestMain` 5 menit, dan langkah "client reconnected" pada uji restart 3 menit. Batas
  "message consumed" tetap 30 s.

---

## RIZ-28 — W4-02 Outbox pattern: event di transaksi yang sama dengan order

- **Branch:** `rizqsyafriano/riz-28-w4-02-outbox-pattern-tulis-event-di` (dari `main` `5a438a9`)
- **Linear:** Backlog → In Progress (2026-12-16)
- **Migrasi:** `000007_outbox_order_events` (unique index event order per tipe, CHECK payload objek)
- **Dokumen:** [`docs/events.md`](../events.md), `docs/database-schema.md` §11

### File

| File | Keterangan |
|---|---|
| `internal/outbox/outbox.go` | `Add(ctx, pgx.Tx, Event)`, `Writer`, `ErrInvalidEvent`, `ErrDuplicateEvent` |
| `internal/outbox/queries/outbox.sql`, `internal/outbox/db/**`, `sqlc.yaml` | Query sqlc `InsertOutboxEvent` (paket `outboxdb`) |
| `internal/order/events.go` | Tipe event & payload versi 1, snapshot order, builder per event |
| `internal/order/queries/orders.sql`, `internal/order/db/orders.sql.go` | `GetOrderEventHeader`, `ListOrderEventItems` |
| `internal/order/checkout.go`, `webhook.go`, `sweeper.go`, `repository.go` | Penulisan event di transaksi masing-masing; `LoadOrderSnapshot` |
| `internal/order/events_test.go`, `fakes_test.go`, `webhook_test.go`, `checkout_test.go`, `sweeper_test.go` | Unit test; outbox in-memory ikut rollback |
| `internal/order/outbox_integration_test.go`, `internal/outbox/*_test.go` | Integration (PostgreSQL asli) dan unit test outbox |
| `internal/integration/migrations_integration_test.go` | Up/down/up `000007` |

### Keputusan

- **Writer yang bisa disubstitusi:** service memegang `outbox.Writer` (`func(ctx, pgx.Tx, outbox.Event) error`,
  default `outbox.Add`). Unit test memakai fake transaksi tanpa koneksi, jadi penulis disubstitusi oleh outbox
  in-memory yang ikut rollback. Tipe parameternya tetap `pgx.Tx`, jadi jaminan "harus dalam transaksi" tidak hilang.
- **`order.created` tanpa nama event/kategori:** dibangun dari data di tangan agar transaksi checkout (jalur war
  tiket) tidak bertambah dua query. `order.paid`/`failed`/`expired` membaca snapshot lengkap di transaksinya.
- **Email hanya di `order.paid`:** hanya consumer e-tiket yang membutuhkannya.
- **Guard database:** `uq_outbox_events_order_event`. Mesin status sudah mencegah event ganda; index ini menjadi
  pertahanan terakhir dan membatalkan transaksi bila ada bug.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| Webhook tidak menulis `order.paid` | `TestIntegrationPaidOrderHasExactlyOneOrderPaidEvent`, `TestPaymentWebhookEventsPerTransition`, `TestOrderPaidPayloadCarriesWhatConsumersNeed` |
| `outbox.Add` menelan unique violation (`return nil`) | `TestIntegrationOutboxRefusesSecondOrderEventOfSameType` |

Kedua file dikembalikan byte-identik (`cmp`).
