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
| Consume | Channel sendiri per consumer, `basic.qos(prefetch=20)`, manual ack. Handler `nil` → `Ack`; error → `Nack(requeue=false)` → DLQ; dihentikan saat shutdown → `Nack(requeue=true)`. Subscribe ulang otomatis setelah reconnect. |
| Rahasia | URL AMQP (berisi kredensial) tidak pernah dicatat; error dial disanitasi. |

## Menjalankan dan memeriksa

```sh
make compose-up      # termasuk RabbitMQ; management UI http://localhost:15672 (user/pass dari .env, default warticket/warticket)
make run-worker      # mendeklarasikan topologi, consumer diagnostics.ping
make mq-ping         # "published and confirmed <id> …"; log worker: "diagnostics ping consumed" message_id=<id>
docker restart warticket-rabbitmq   # API & worker mencatat "rabbitmq connection lost" lalu "rabbitmq connected"
```
