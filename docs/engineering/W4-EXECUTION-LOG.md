# W4 Execution Log — Queue, Outbox, Retry & DLQ

Catatan eksekusi milestone W4 (`RIZ-27` … `RIZ-33`). Diperbarui setiap issue selesai. Matriks requirement:
[`W4-REQUIREMENTS-MATRIX.md`](W4-REQUIREMENTS-MATRIX.md).

## Status milestone

| Issue | Judul | Status |
|---|---|---|
| RIZ-27 | W4-01 Setup RabbitMQ: exchange & queue | ✅ Done (PR #23, merge `5a438a9`) |
| RIZ-28 | W4-02 Outbox pattern | ✅ Done (PR #24, merge `78c7ce6`) |
| RIZ-29 | W4-03 Outbox relay | ✅ Done (PR #25, merge `9f95261`) |
| RIZ-30 | W4-04 Consumer e-tiket + email | ✅ Done (PR #26, merge `0917809`) |
| RIZ-31 | W4-05 Consumer rekap penjualan | ✅ Done (PR #27, merge `d8fba1c`) |
| RIZ-32 | W4-06 Retry backoff & DLQ | ✅ Done (PR #28, merge `db07f0c`) |
| RIZ-33 | W4-07 Integration test ketahanan | ✅ Done (PR #29, squash-merge) |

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
- **Linear:** Backlog → In Progress → Done (2026-12-16), PR #24 di-merge squash `78c7ce6` (tree = head PR `45c7d9d`)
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

---

## RIZ-29 — W4-03 Outbox relay: kirim event dari Postgres ke RabbitMQ

- **Branch:** `rizqsyafriano/riz-29-w4-03-outbox-relay-kirim-event-dari` (dari `main` `78c7ce6`)
- **Linear:** Backlog → In Progress → Done (2026-12-16), PR #25 di-merge squash `9f95261` (tree = head PR `842b3d0`)
- **Migrasi:** `000008_outbox_relay` (`attempts`, `last_error`, index `published_at`)
- **Dokumen:** `docs/messaging.md` § Relay outbox, ADR-003 §4.1 (polling vs CDC), `docs/database-schema.md` §12

### File

| File | Keterangan |
|---|---|
| `internal/outbox/relay.go` | `Relay` (`Run`, `RelayOnce`, `Cleanup`, `Backlog`), `Publisher`, `RelayConfig` |
| `internal/outbox/queries/outbox.sql`, `internal/outbox/db/**` | `ClaimUnpublishedEvents` (`SKIP LOCKED`), `MarkEventsPublished`, `RecordPublishFailure`, `OutboxBacklog`, `DeletePublishedBefore` |
| `internal/*/db/models.go` | Regenerasi sqlc: hanya `OutboxEvent.Attempts` dan `LastError` (7 paket) |
| `internal/platform/config/*` | `OUTBOX_POLL_INTERVAL`, `OUTBOX_BATCH_SIZE`, `OUTBOX_PUBLISH_TIMEOUT`, `OUTBOX_RETENTION`, `OUTBOX_CLEANUP_INTERVAL` |
| `internal/app/app.go` | Worker menjalankan relay bila RabbitMQ dikonfigurasi |
| `internal/outbox/relay_integration_test.go`, `outbox_test.go` | 10 integration test (PostgreSQL + RabbitMQ asli) dan unit test |

### Verifikasi manual (dev)

Migrasi `000008` diterapkan (up saja). `bin/worker` → `outbox relay started`. Baris `diagnostics.ping` di-commit
lewat `psql` → worker `diagnostics ping consumed message_id=43cc87f9…` (ID baris yang sama), `published_at -
created_at` = 368 ms, `attempts` 0. SIGTERM → `outbox relay stopped gracefully published=1`. Log tanpa kredensial.

### Temuan dari mutation test

Mutasi "hapus `FOR UPDATE SKIP LOCKED`" membuat `TestIntegrationTwoRelaysPublishEveryEventExactlyOnce` gagal
(1.000 pesan untuk 500 event, terdeteksi). Tetapi `TestIntegrationRelaySkipsRowsLockedByAnotherRelay` **menggantung**
sampai batas 10 menit `go test`: `UPDATE published_at` menunggu lock yang dipegang test, dan konteks bookkeeping
(`context.WithoutCancel`) tidak punya batas waktu. Ini juga kelemahan produksi: statement yang macet (lock,
koneksi mati) bisa menahan relay dan shutdown worker. Perbaikan: transaksi relay ditulis manual dengan batas
10 s per statement (begin, claim, update, commit, rollback), tetap tidak ikut shutdown. Setelah perbaikan mutasi
yang sama gagal dalam 10 s (`mark outbox rows published: timeout`).

| Mutasi | Test yang gagal |
|---|---|
| Tanpa `FOR UPDATE SKIP LOCKED` | `TestIntegrationTwoRelaysPublishEveryEventExactlyOnce` (1.000 pesan), `TestIntegrationRelaySkipsRowsLockedByAnotherRelay` (timeout 10 s) |
| Kegagalan dicatat ke baris yang salah | `TestIntegrationRelayRecordsFailureAndRetries` |

File dikembalikan byte-identik (`cmp`). Percobaan mutasi kedua pertama kali tidak ter-compile (import tak terpakai)
dan tidak dihitung; diulang dengan mutasi yang ter-compile.

---

## RIZ-30 — W4-04 Consumer order.paid: konfirmasi order & kirim e-tiket

- **Branch:** `rizqsyafriano/riz-30-w4-04-consumer-orderpaid-konfirmasi` (dari `main` `9f95261`)
- **Linear:** Backlog → In Progress → Done (2026-12-16), PR #26 di-merge squash `0917809` (tree = head PR `e9176a1`)
- **Migrasi:** `000009_tickets` (`processed_messages`, `tickets`, `ticket_emails`, `orders.confirmed_at`)
- **Dependency baru:** `github.com/wneessen/go-mail v0.8.1`, `github.com/skip2/go-qrcode`. go-mail v0.8.2 meminta Go ≥ 1.26.10 dan
  menaikkan direktif `go` modul; ditolak (perubahan toolchain lintas proyek), dipakai v0.8.1 (`go 1.25.0`), `go.mod` tetap `go 1.26.2`.
- **Perubahan lintas milestone:** query order W3 (`CreateOrder`, `GetOrderByID`, `GetOrderByReservationID`,
  `SetOrderPaymentRef`) ikut membaca `confirmed_at` agar sqlc tetap memakai model `orderdb.Order`. Hanya kolom baca
  tambahan; seluruh test W3 (unit, integration, e2e) hijau.

### Verifikasi manual (dev)

1. `docker compose … up -d --wait mailpit` → `warticket-mailpit Healthy`; postgres/redis/rabbitmq/paysim tetap berjalan (uptime tidak berubah).
2. Migrasi `000009` diterapkan ke DB dev (up saja).
3. `bin/api` + `bin/worker`: consumer `order.paid.ticket`, `order.paid.confirm` dimulai.
4. Percobaan pertama: webhook paysim (container) gagal 5× `connect: connection refused` ke `host.docker.internal:8082`
   (Docker Desktop + WSL: alamat itu mengarah ke Windows, bukan proses di WSL). Order itu tetap `PENDING_PAYMENT` dan akan
   kedaluwarsa normal lewat sweeper. Ditambahkan ke Troubleshooting README.
5. Paysim dijalankan di host (`bin/paysim`, port 8091), API diarahkan ke sana. User demo baru → reservasi 2 kursi VIP →
   checkout → pay → **email masuk Mailpit 0,6 s setelah pay**, `confirmed_at` dan `email_sent_at` terisi, endpoint tiket
   menampilkan 2 kode berbeda + QR. Screenshot: `docs/images/mailpit-eticket.png` (headless Chromium milik Playwright di
   `~/.cache`, karena MCP browser meminta Chrome sistem).
6. Semua proses yang dijalankan dihentikan dengan SIGTERM: shutdown graceful, 0 ERROR, 0 kredensial di log.

### Temuan dari test

- go-mail menulis `Content-Id` apa adanya; RFC 2392 meminta `<id>`. Sekarang diberi kurung sudut, URL `cid:` tanpa kurung.
- Mutasi E (cek `processed_messages` dimatikan) awalnya **lolos**: `uq_tickets_order_seq` dan lease email tetap
  menjaga hasil akhir, jadi lapisan idempotent receiver tidak teruji sendiri. Ditambah
  `TestIntegrationDuplicateMessageStopsAtProcessedMessages` (menghitung kode yang dibuat); mutasi E kini tertangkap.
- Pada `Confirmer`, dedupe `processed_messages` juga dilapisi guard `confirmed_at IS NULL`; mutasi pada salah satunya
  tidak mengubah hasil (dua lapis pertahanan, dicatat, bukan celah).

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| A: klaim email mengabaikan `email_sent_at` | `TestIntegrationSameMessageThreeTimesIssuesTicketsAndEmailOnce` |
| B: kirim gagal tidak melepas lease | `TestIntegrationFailedEmailIsRetriedWithoutNewTickets` |
| C: tanpa `ON CONFLICT (order_id, seq)` | `TestIntegrationDifferentMessageSameOrderAddsNoTickets` |
| D: konfirmasi tanpa syarat `status='PAID'` | `TestIntegrationConfirmerRecordsConfirmationOnce` |
| E: dedupe `processed_messages` dimatikan | `TestIntegrationDuplicateMessageStopsAtProcessedMessages` (9 kode untuk 3 delivery) |

Semua file dikembalikan byte-identik (`cmp`).

---

## RIZ-31 — W4-05 Consumer rekap penjualan per event

- **Branch:** `rizqsyafriano/riz-31-w4-05-consumer-rekap-penjualan-per` (dari `main` `0917809`)
- **Linear:** Backlog → In Progress → Done (2026-12-17), PR #27 di-merge squash `d8fba1c` (tree = head PR `80f0544`)
- **Migrasi:** `000010_sales_summary` (+ backfill order `PAID` tanpa event `order.paid`)
- **Kode:** `internal/report` (consumer, read model, admin handler, Compare), `cmd/verifysummary` (`make verify-summary`)

### Verifikasi manual (dev)

Migrasi `000010` diterapkan (up saja); backfill 0 baris (satu-satunya order `PAID` punya event). Worker dijalankan:
event `order.paid` order demo RIZ-30 yang menunggu di `order.paid.report` diproses (`sale added to summary`). Rekap:
Jakarta Stadium Flash Concert / VIP Seated, 2 tiket, Rp3.000.000, 1 order. `make verify-summary` → `OK: sales_summary
matches PAID orders (1 event/category rows)`, exit 0. Worker dihentikan SIGTERM, 0 ERROR.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| A: dedupe `processed_messages` dimatikan | `TestIntegrationDuplicateMessagesAddOnce` (13 delivery → 39 tiket, 13 order), `TestIntegrationHundredPaidOrders…` |
| B: upsert menimpa, bukan menambah | `TestIntegrationHundredPaidOrders…` (rekap 1 tiket vs 93) |
| C: order dihitung per item, bukan per kategori | `TestDecodePaidAndSales` |
| D: perbandingan menghitung semua status | `TestIntegrationHundredPaidOrders…` (88 vs 78 tiket: order FAILED ikut terhitung) |

Percobaan pertama mutasi A tidak ter-compile (variabel tak terpakai) dan tidak dihitung; diulang dengan mutasi yang
ter-compile. Selama run ulang itu, audit proses (atas permintaan owner): satu proses `report.test` aktif ±33 s, CPU 5–7 %
(menunggu boot container Testcontainers), selesai sendiri; tidak ada proses menggantung. Semua file dikembalikan
byte-identik (`cmp`), salinan cadangan di scratchpad dihapus, 0 penanda `MUTATION` di source.

### Gate: flake container saat `make test-integration`

Run penuh pertama: `internal/ticket` FAIL di TestMain, bukan di test: `start postgres container: … wait until ready:
external check: dial: context deadline exceeded` setelah ±61 s. Penyebab: `tcpostgres.BasicWaitStrategies` memberi tiap
pengecekan default 60 s (`defaultStartupTimeout`), sedangkan deadline TestMain 5 menit tidak berpengaruh; dengan ±13 paket
yang menyalakan container bersamaan (RIZ-31 menambah satu), Postgres `ticket` siap lebih lambat dari 60 s. Perbaikan
(test infra lintas milestone, alasan ini): `testutil.StartPostgres` memakai pengecekan yang sama dengan deadline 3 menit
(`containerStartupTimeout`). Run penuh ulang: 25 paket ok, 0 DATA RACE, `internal/ticket` ok (45 s); e2e ok (42 s).

---

## RIZ-32 — W4-06 Retry dengan exponential backoff, DLQ & replay

- **Branch:** `rizqsyafriano/riz-32-w4-06-retry-dengan-exponential-backoff` (dari `main` `d8fba1c`)
- **Linear:** In Progress → Done (2026-12-17), PR #28 di-merge squash `db07f0c` (tree = head PR `92ac0d1`)
- **Audit awal:** sisa W4 = RIZ-32 (In Progress) dan RIZ-33 (Backlog, diblokir RIZ-32); RIZ-27..31 Done dengan PR
  ter-merge. Keputusan C2/C3 di matriks dipakai apa adanya.
- **Kode:** `internal/platform/mq` (`retry.go`, `dlq.go`, publish mandatory + `ErrUnroutable`), `internal/messaging`
  (antrean delay, `requeue.<queue>`, `RetryPolicy`), `internal/dlq` (endpoint admin), `MQ_RETRY_DELAYS`,
  sentinel consumer membungkus `mq.ErrPermanent`. Test infra: Mailpit di port host tetap + `Stop`/`Start`.

### Temuan saat implementasi

Publish ke default exchange tanpa `mandatory` di-confirm broker walau antrean tujuan tidak ada: salinan retry/DLQ
akan dibuang dan pesan asli tetap di-ack, artinya pesan hilang bila antrean delay terhapus manual. Diperbaiki:
salinan diterbitkan `mandatory`, `basic.return` (datang sebelum ack) dideteksi → `ErrUnroutable` → pesan asli
`Nack` ke `orders.dlx`. Dibuktikan `TestIntegrationUnroutableRetryFallsBackToTheDeadLetterExchange` (mutasi M7).

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| M1: batas retry diabaikan | `TestDecide`, `TestIntegrationRetriesWithGrowingDelaysThenDeadLetters` (tidak pernah ke DLQ) |
| M2: delay tidak naik (selalu `Delays[0]`) | `TestDecide`, `TestIntegrationRetriesWithGrowingDelays…` (gap tidak naik) |
| M3: transisi DLQ dihapus (ack saja) | `TestIntegrationRetriesWithGrowingDelays…`, `TestIntegrationPermanentErrorSkipsRetries` |
| M4: penjaga run replay dihapus | `TestIntegrationReplayOfAStillFailingMessageDoesNotLoop` (replay 100× pesan yang sama) |
| M5: replay memberi message id baru | `TestIntegrationPeekThenReplay` |
| M6: payload rusak tidak permanen | `TestIntegrationPoisonMessageIsDeadLetteredAndOthersFlow` (di-retry 3× dulu) |
| M7: salinan retry tidak mandatory | `TestIntegrationUnroutableRetryFallsBackToTheDeadLetterExchange` (pesan hilang) |

Semua file dikembalikan byte-identik (`cmp`), cadangan di scratchpad dihapus.

### Gates & verifikasi dev

- `make test` ok; `make test-integration` 26 paket ok, 0 DATA RACE (mq 86.8 %, dlq 95.6 %, messaging 100 %, ticket
  87.0 %); `make test-e2e` ok; lint 3 tag set bersih; `sqlc diff` bersih; `make build` ok.
- Skenario kritis diulang 3× (`-count=3 -race`): semua retry/replay mq dan dua test AC ticket lulus.
- Dev (broker yang sudah ada): API + worker dijalankan dengan `.env.example`; topologi baru terdeklarasi tanpa konflik
  (12 antrean `*.retry.{5s,30s,2m}`, binding `requeue.*`). `GET /v1/admin/dlq/order.paid.ticket` (admin) → 200
  `depth 0`; `POST …/replay` → 200 `replayed 0` + log WARN `dead-letter queue replayed` dengan `admin_id`;
  antrean tak dikenal → 404. Proses dihentikan SIGTERM; 0 ERROR, 0 kredensial di log. Mailpit dev tidak dimatikan
  (skenario Mailpit mati dibuktikan di Testcontainers).

## RIZ-33 — W4-07 Integration test ketahanan queue & worker

- **Branch:** `rizqsyafriano/riz-33-w4-07-integration-test-queue-worker` (dari `main` `db07f0c`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #29 (2026-12-17)
- **Kode:** `test/resilience/resilience_test.go` (4 skenario, worker asli in-process), `make test-resilience`,
  README § Ketahanan. Perbaikan produk: `ticket.ErrEmailInProgress` + validasi config lease vs retry. Test infra:
  start ulang container Postgres/Redis bila port host tidak bisa dihubungi.

### Temuan: email bisa hilang bila worker mati saat memegang lease (celah W4-04)

Delivery yang menemukan lease email masih dipegang delivery lain dulu di-ack (dianggap "sedang dikirim"). Bila
pemegang lease mati keras (OOM/kill) sebelum `email_sent_at` atau pelepasan lease, tidak ada pesan yang tersisa
untuk mengirim email setelah lease habis → email hilang selamanya. Diperbaiki: consumer mengembalikan
`ticket.ErrEmailInProgress` (error sementara) → retry W4-06 → setelah lease habis email terkirim. Agar retry
pasti melewati lease, config menolak `TICKET_EMAIL_LEASE` ≥ jumlah `MQ_RETRY_DELAYS` (default 2 m < 2 m 35 s).
Dibuktikan `TestIntegrationEmailLeaseOfACrashedWorkerIsRetriedNotLost` (mutasi R4).

### Gate: 5× berturut-turut

| Putaran | Hasil | Penyebab / tindakan |
|---|---|---|
| 1 | 4/5 (run 3 gagal sebelum test mana pun jalan) | `start postgres container: … external check: dial: context deadline exceeded` setelah 180 s: port host acak Docker Desktop (WSL 2) tidak bisa dihubungi walau DB siap. testutil: cek port 45 s lalu container baru (maks 3) |
| 2 | 4/5 (run 5 gagal sebelum test mana pun jalan) | Hal yang sama pada Redis. Retry dibuat generik (`startWithRetries`) untuk Postgres dan Redis, error menyebut port |
| 3 | **5/5** lulus berturut-turut, 0 DATA RACE, 82–115 s per run | Run 4 memakai retry sekali (Redis `localhost:33662` tak terjangkau → container baru) |

Semua kegagalan terjadi saat container start, tidak pernah di skenario; di 14 run yang sampai ke test, 56/56
skenario lulus.

### Mutation test

| Mutasi | Hasil |
|---|---|
| R1: relay menandai publish gagal sebagai terkirim | Tertangkap: `TestResilienceBrokerRestartDuringRelay` (event hilang, timeout 90 s) |
| R2: report mengabaikan `processed_messages` | Tertangkap: `TestResilienceManualDuplicatesChangeNothing` (rekap dobel) |
| R3: error permanen di-retry | Tertangkap: `TestResiliencePoisonMessageGoesToTheDeadLetterQueue` (reason `retries-exhausted`) |
| R4: `ErrEmailInProgress` dikembalikan jadi ack | Tertangkap: `TestIntegrationEmailLeaseOfACrashedWorkerIsRetriedNotLost` |
| R5: pesan in-flight di-ack (bukan requeue) saat shutdown | **Lolos** dari skenario 1 (handler nyata biasanya selesai sebelum melihat cancel; ack setelah sukses tetap benar). Tertangkap deterministik oleh `TestIntegrationShutdownRequeuesInFlightMessage` (W4-01) di `make test-integration` |
| R6: validasi lease vs retry dihapus | Tertangkap: config `TestParse` |

Semua file dikembalikan byte-identik (`cmp`), cadangan dihapus.
