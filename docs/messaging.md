# Messaging: RabbitMQ Topology

Keputusan dan alasannya: [ADR-003](adr/003-rabbitmq-vs-kafka.md). Kode: `internal/platform/mq` (klien),
`internal/messaging` (nama dan deklarasi topologi).

## Topologi (W4-01)

```mermaid
flowchart LR
    P[API / worker<br/>publisher confirms] -->|routing key = event type| X{{"orders<br/>(topic)"}}

    X -->|order.paid| QC[order.paid.confirm]
    X -->|order.paid| QT[order.paid.ticket]
    X -->|order.paid| QR[order.paid.report]
    X -->|diagnostics.ping| QD[diagnostics.ping]

    QC -. reject .-> DLX{{"orders.dlx<br/>(direct)"}}
    QT -. reject .-> DLX
    QR -. reject .-> DLX
    QD -. reject .-> DLX

    DLX -->|order.paid.confirm| DC[order.paid.confirm.dlq]
    DLX -->|order.paid.ticket| DT[order.paid.ticket.dlq]
    DLX -->|order.paid.report| DR[order.paid.report.dlq]
    DLX -->|diagnostics.ping| DD[diagnostics.ping.dlq]
```

| Objek | Jenis | Keterangan |
|---|---|---|
| `orders` | exchange topic, durable | Semua event order; routing key = tipe event (`order.paid`, …). |
| `orders.dlx` | exchange direct, durable | Menerima pesan yang ditolak; routing key = nama antrean asal (`x-dead-letter-routing-key`). |
| `order.paid.confirm` / `.ticket` / `.report` | antrean durable | Satu antrean per consumer, semuanya di-bind ke `order.paid` (fan-out). `x-dead-letter-exchange = orders.dlx`. |
| `<antrean>.dlq` | antrean durable | Pesan yang ditolak dari antrean itu saja, tidak tercampur antar consumer. |
| `diagnostics.ping` | antrean durable | Cek konektivitas end-to-end: `make mq-ping` menerbitkan satu pesan, worker mencatat `diagnostics ping consumed`. |

Topologi dideklarasikan setiap kali API atau worker (re)connect (`ExchangeDeclare`/`QueueDeclare`/`QueueBind`
idempoten). Argumen antrean yang sudah ada tidak bisa diubah; perubahan argumen = antrean bernama baru.

Pesan tanpa binding (mis. `order.created`) di-confirm lalu dibuang broker. Event tetap tercatat di `outbox_events`.

## Pesan

Body JSON (envelope), `content-type: application/json`, `delivery_mode: persistent`:

```json
{
  "id": "0b6f…",                  // juga AMQP message_id; dipakai consumer untuk deduplikasi
  "type": "order.paid",
  "occurred_at": "2026-12-16T15:00:00Z",
  "payload": { … },                // skema per tipe: docs/events.md (W4-02)
  "trace_id": "…"                  // opsional, disiapkan untuk tracing (W7)
}
```

## Perilaku klien (`internal/platform/mq`)

| Aspek | Perilaku |
|---|---|
| Koneksi | Satu koneksi per proses, diawasi `Client.Run`: dial → deklarasi topologi → channel publish mode confirm. Putus (`NotifyClose` koneksi atau channel publish) → sambung ulang dengan backoff 250 ms → 10 s + jitter. Startup tidak menunggu broker. |
| Publish | Channel publish dijaga mutex (channel AMQP tidak thread-safe); `Publish` menunggu publisher confirm. Nack atau channel tertutup → `ErrNotConfirmed`/error, pemanggil mengulang. |
| Consume | Channel sendiri per consumer, `basic.qos(prefetch=20)`, manual ack. Handler `nil` → `Ack`; error → retry atau DLQ (§ Retry & DLQ); dihentikan saat shutdown → `Nack(requeue=true)`. Subscribe ulang otomatis setelah reconnect. |
| Rahasia | URL AMQP (berisi kredensial) tidak pernah dicatat; error dial disanitasi. |

## Relay outbox (W4-03)

Event tidak pernah diterbitkan langsung dari handler. Checkout, webhook dan sweeper menulis ke `outbox_events` di
transaksinya ([events.md](events.md)); relay di `cmd/worker` (`internal/outbox/relay.go`) yang mengirimnya.

```mermaid
sequenceDiagram
    participant R as Relay (worker)
    participant PG as PostgreSQL
    participant MQ as RabbitMQ
    loop tiap OUTBOX_POLL_INTERVAL (500 ms), langsung lagi setelah batch penuh
        R->>PG: BEGIN; SELECT … WHERE published_at IS NULL ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED
        loop tiap baris
            R->>MQ: publish (exchange orders, routing key = event_type, message_id = outbox id)
            MQ-->>R: confirm (ack)
        end
        R->>PG: UPDATE published_at = now() untuk yang di-confirm; COMMIT
    end
```

| Aspek | Perilaku |
|---|---|
| Paralel | Beberapa relay (beberapa worker) aman: `SKIP LOCKED` membuat setiap baris diklaim satu relay saja. Diuji: 2 relay, 500 event → tepat 500 pesan. |
| Gagal publish | Publish pertama yang gagal menghentikan batch. Barisnya dapat `attempts + 1` dan `last_error`; baris itu dan sisanya tetap tertunda untuk polling berikutnya. |
| Broker mati | Selama klien terputus, relay tidak mengklaim apa pun (tidak memegang lock). Commit di checkout/webhook tetap jalan; backlog terkirim setelah broker kembali (diuji: mati 30 s). |
| Shutdown | Baris yang sudah di-confirm tetap ditandai terkirim; baris yang terpotong tidak dihitung gagal. |
| Jaminan | **At-least-once.** Kalau relay mati setelah confirm dan sebelum commit, baris itu dikirim ulang. Consumer deduplikasi per `message_id`. |
| Metrik | Log `outbox backlog` tiap 30 s (`pending`, `oldest_age`, `published`, `broker_connected`); `WARN outbox backlog is not draining` bila baris tertua > 1 menit. |
| Retensi | Baris terkirim > `OUTBOX_RETENTION` (7 hari) dihapus per 1.000 baris tiap `OUTBOX_CLEANUP_INTERVAL`. |

Batch dibatasi 100 baris dan publish berhenti pada kegagalan pertama, sehingga transaksi yang memegang lock baris
tetap pendek. `LISTEN/NOTIFY` (opsional di Linear) tidak dipakai: polling 500 ms sudah memenuhi target < 1 s
(terukur ≈ 0,4–0,5 s), tanpa koneksi PostgreSQL khusus yang harus dijaga.

## Retry & DLQ (W4-06)

Kegagalan sementara (SMTP mati, DB sibuk) tidak boleh menghilangkan pesan; pesan rusak tidak boleh berputar dan
menyumbat antrean. Consumer membedakan dua jenis error:

| Error handler | Contoh | Tindakan |
|---|---|---|
| Membungkus `mq.ErrPermanent` | `ticket.ErrInvalidMessage`, `ticket.ErrOrderNotPaid`, `report.ErrInvalidMessage` (payload rusak, order tidak ada / bukan PAID) | Langsung ke `<antrean>.dlq`, tanpa retry. |
| Lainnya | SMTP connection refused, timeout DB | Retry ke-*n* lewat `<antrean>.retry.<delay>`; setelah retry terakhir → `<antrean>.dlq`. |

```mermaid
flowchart LR
    X{{"orders<br/>(topic)"}} -->|order.paid| Q[order.paid.ticket]
    Q --> C[consumer]
    C -->|ok| ACK[ack]
    C -->|"error sementara,<br/>retry n < 3"| R1["order.paid.ticket.retry.5s / .30s / .2m<br/>(TTL per pesan = delay + jitter ≤ 20%)"]
    R1 -. "TTL habis → dead-letter<br/>ke orders, key requeue.order.paid.ticket" .-> X
    X -->|requeue.order.paid.ticket| Q
    C -->|"ErrPermanent, atau<br/>sudah 3× retry"| DLQ[order.paid.ticket.dlq]
    DLQ -->|"GET /v1/admin/dlq/{queue}<br/>(peek)"| A[admin]
    A -->|"POST /v1/admin/dlq/{queue}/replay"| X
```

**Siklus hidup sebuah pesan**

1. Percobaan 1 gagal sementara → consumer menerbitkan salinan (message id, type, body sama) ke
   `<antrean>.retry.<Delays[0]>` dengan header `x-retry-count = 1`, `x-last-error`, dan TTL per pesan
   `Delays[0] + jitter`. Salinan di-*confirm* broker dulu, baru pesan asli di-`Ack`.
2. Saat TTL habis, broker mengirimnya ke `orders` dengan routing key `requeue.<antrean>`, yang hanya di-bind ke
   antrean asal (keputusan C2): retry e-tiket tidak pernah sampai lagi ke consumer konfirmasi atau rekap.
3. Percobaan ke-4 gagal (`x-retry-count = 3`) → salinan ke `<antrean>.dlq` dengan `x-dead-letter-reason =
   retries-exhausted`, `x-dead-lettered-at`, `x-last-error`. Error permanen → langsung, `x-dead-letter-reason =
   permanent`, `x-retry-count = 0`.

**Kebijakan** (`MQ_RETRY_DELAYS`, default `5s,30s,2m`; keputusan C3): maksimal `len + 1` = 4 percobaan.
Delay harus naik, 1–5 nilai, masing-masing 100 ms–1 jam. Jitter acak `[0, delay/5]` (crypto/rand) supaya pesan
yang gagal bersamaan tidak kembali bersamaan; TTL antrean delay = `delay + delay/5` sebagai batas atas. Nama
antrean delay memuat delay-nya, karena argumen antrean tidak bisa diubah setelah dideklarasikan: mengganti
`MQ_RETRY_DELAYS` mendeklarasikan antrean baru; pesan di antrean lama tetap kembali normal.

**Log:** setiap retry `WARN` `message scheduled for retry` (`attempt`, `max_attempts`, `retry_in`, `error`);
masuk DLQ `ERROR` `message moved to the dead-letter queue` (`reason`). Body pesan tidak pernah dicatat.

**Tidak ada pesan hilang.** Setiap langkah = publish (confirm) lalu ack. Crash di antaranya menghasilkan pesan
ganda, bukan hilang; consumer idempoten (`processed_messages`, `uq_tickets_order_seq`, lease `ticket_emails`). Salinan
retry/DLQ diterbitkan *mandatory*: bila antrean tujuan tidak ada (mis. dihapus manual), broker mengembalikannya
(`ErrUnroutable`) dan pesan asli di-`Nack` ke `orders.dlx` → tetap berakhir di DLQ. Tidak pernah
`Nack(requeue=true)` untuk kegagalan, jadi tidak ada loop panas. Antrean delay dan DLQ durable, pesan persistent:
retry yang sedang menunggu selamat dari restart worker maupun broker.

### Peek & replay (admin)

| Endpoint | Perilaku |
|---|---|
| `GET /v1/admin/dlq/{queue}?limit=20` (1–100) | Melihat pesan teratas `{queue}.dlq` tanpa menghapusnya (`basic.get` tanpa ack di channel sendiri lalu channel ditutup → pesan kembali ke posisinya). Respons: `depth`, dan per pesan `message_id`, `type`, `dead_letter_reason`, `last_error`, `retry_count`, `replay_count`, `dead_lettered_at`, `body` (JSON, ≤ 64 KiB) atau `body_text` (bukan JSON, dipotong 4 KiB). |
| `POST /v1/admin/dlq/{queue}/replay?limit=100` (1–1000) | Memindahkan pesan dari `{queue}.dlq` ke `orders` dengan key `requeue.{queue}` (hanya antrean asal). Message id tetap (consumer mengenali pekerjaan yang sudah terjadi); `x-retry-count` mulai dari 0 lagi, `x-replay-count` +1, `x-replay-id` = id run ini. Pesan di DLQ baru di-ack setelah salinannya di-confirm. Respons: `replay_id`, `replayed`, `remaining`. |

- `{queue}` hanya salah satu antrean kerja (`order.paid.confirm`, `order.paid.ticket`, `order.paid.report`,
  `diagnostics.ping`); lainnya `404 UNKNOWN_QUEUE`. Keduanya butuh JWT role `admin` (401/403); broker tidak
  terhubung → `503 BROKER_UNAVAILABLE`. Setiap replay dicatat `WARN dead-letter queue replayed` dengan `admin_id`.
- Replay yang gagal lagi kembali ke DLQ lewat jalur retry biasa (dengan `x-replay-count` naik). Satu run tidak
  pernah memindahkan pesan yang sama dua kali: pesan yang sudah membawa `x-replay-id` run itu menghentikan run.
- Dua replay bersamaan aman: `basic.get` memberi tiap pesan ke satu run saja.
- Replay dua kali untuk pesan yang sama (operator mengulang) tidak menggandakan tiket maupun email: consumer
  idempoten (`TestIntegrationMailpitDownRetriesThenReplaySendsOnce`).

### Runbook

1. **Lihat apa yang gagal:** `GET /v1/admin/dlq/order.paid.ticket` → baca `dead_letter_reason` dan `last_error`.
   Pantau juga kedalaman antrean di management UI (`http://localhost:15672`): `*.dlq` > 0 perlu tindakan; antrean
   `*.retry.*` yang terus terisi menandakan dependensi sedang mati.
2. **`retries-exhausted`** (mis. `smtp: … connection refused`): perbaiki dependensinya (nyalakan Mailpit/SMTP),
   lalu `POST /v1/admin/dlq/order.paid.ticket/replay`.
3. **`permanent`** (payload rusak, order tidak ada): replay tidak akan menolong. Perbaiki penyebabnya (bug
   produsen/data) dulu; pesan yang tetap tidak bisa diproses kembali ke DLQ setelah replay dan bisa dibiarkan
   sebagai jejak audit.
4. **`rejected`** (`x-first-death-reason`): salinan retry tidak bisa diterbitkan (antrean delay hilang atau
   broker menolak). Restart worker mendeklarasikan ulang topologi; lalu replay.

## Menjalankan dan memeriksa

```sh
make compose-up      # termasuk RabbitMQ; management UI http://localhost:15672 (user/pass dari .env, default warticket/warticket)
make run-worker      # mendeklarasikan topologi; consumer diagnostics.ping, order.paid.ticket, order.paid.confirm, order.paid.report (docs/events.md)
make mq-ping         # "published and confirmed <id> …"; log worker: "diagnostics ping consumed" message_id=<id>
docker restart warticket-rabbitmq   # API & worker mencatat "rabbitmq connection lost" lalu "rabbitmq connected"

# Jalur outbox → relay → RabbitMQ → consumer, tanpa checkout:
make psql   # lalu: INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
            #       VALUES (gen_random_uuid(), 'diagnostics', gen_random_uuid(), 'diagnostics.ping', '{"version": 1}');
            # worker: "diagnostics ping consumed" message_id=<id baris>; published_at terisi
```
