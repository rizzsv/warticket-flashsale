# Event Order (Outbox)

Event domain order ditulis ke tabel `outbox_events` di **transaksi yang sama** dengan perubahan order yang
diumumkannya (W4-02, transactional outbox). Order dan event-nya commit bersama atau rollback bersama, jadi tidak
ada order `PAID` tanpa `order.paid` dan tidak ada `order.paid` untuk order yang tidak jadi dibayar. Relay (W4-03)
menerbitkan baris yang belum terkirim ke RabbitMQ: exchange `orders`, routing key = `event_type`
(lihat [messaging.md](messaging.md)).

Jaminan pengiriman ke consumer adalah **at-least-once**. Event bisa sampai lebih dari sekali, misalnya kalau relay
mati setelah publish dan sebelum menandai baris terkirim. Consumer wajib idempotent dan mendeduplikasi per `id`.
Sistem ini tidak menjanjikan exactly-once delivery.

## Kontrak umum

| Aspek | Aturan |
|---|---|
| Penulisan | `outbox.Add(ctx, tx pgx.Tx, event)`. Parameter bertipe `pgx.Tx`, jadi pool atau koneksi biasa tidak bisa dipakai (tidak compile). |
| Identitas | `outbox_events.id` (UUID) = `id` envelope = AMQP `message_id`. Kunci deduplikasi consumer. |
| Agregat | `aggregate_type = 'order'`, `aggregate_id` = ID order. |
| Satu kali per order | Setiap tipe event terjadi paling banyak sekali per order. Database menjaganya (`uq_outbox_events_order_event`); percobaan kedua membatalkan seluruh transaksi. |
| Versi | Setiap payload punya `"version": 1`. Perubahan yang tidak kompatibel menaikkan versi; field baru yang opsional tidak. |
| Waktu | `occurred_at` envelope = `outbox_events.created_at`; semua waktu di payload UTC, RFC 3339. |
| Uang | Integer Rupiah (`amount`, `unit_price_idr`), tanpa desimal. |
| Data pribadi | Email pembeli hanya ada di `order.paid`, karena consumer e-tiket butuh untuk mengirim tiket. Event lain hanya membawa `user_id`. |

Envelope yang diterbitkan relay (W4-01, [messaging.md](messaging.md#pesan)):

```json
{ "id": "<outbox_events.id>", "type": "order.paid", "occurred_at": "<created_at>", "payload": { ... } }
```

### Item (`items[]`)

| Field | Tipe | Keterangan |
|---|---|---|
| `event_id` | UUID | Event (konser) |
| `event_name` | string | Nama event. Tidak ada di `order.created`. |
| `category_id` | UUID | Kategori tiket |
| `category_name` | string | Nama kategori. Tidak ada di `order.created`. |
| `qty` | int | Jumlah tiket |
| `unit_price_idr` | int | Harga satuan saat checkout |

`order.created` dibuat di dalam transaksi checkout dari data yang sudah ada di tangan, supaya transaksi di jalur
war tiket tetap pendek; nama event dan kategori karena itu tidak disertakan.

## Event

| Event | Kapan ditulis | Transaksi | Consumer (W4) |
|---|---|---|---|
| `order.created` | Checkout: reservasi `HELD` → order `PENDING_PAYMENT` | `CheckoutService.Checkout` | belum ada (pesan tanpa binding dibuang broker; tetap tercatat di outbox) |
| `order.paid` | Webhook: `PENDING_PAYMENT` → `PAID` | `PaymentWebhookService.Process` | `order.paid.confirm`, `order.paid.ticket`, `order.paid.report` |
| `order.failed` | Webhook: `PENDING_PAYMENT` → `FAILED` | `PaymentWebhookService.Process` | belum ada |
| `order.expired` | Worker: `PENDING_PAYMENT` → `EXPIRED` (lewat `pay_before`) | `ExpirySweeper.SweepOnce` | belum ada |

Tidak ada event untuk `PAID_AFTER_EXPIRY` dan `REFUND_REQUIRED` (keputusan C5): order itu tidak punya stok, jadi
tidak boleh menghasilkan tiket. Retry checkout dengan `Idempotency-Key` yang sama melanjutkan order yang sudah ada
dan tidak menulis `order.created` lagi.

### `order.created`

```json
{
  "version": 1,
  "order_id": "6f1c…",
  "user_id": "a3d0…",
  "reservation_id": "c9e2…",
  "items": [{ "event_id": "1b7e…", "category_id": "5d40…", "qty": 2, "unit_price_idr": 750000 }],
  "amount": 1500000,
  "pay_before": "2026-12-16T15:15:00Z"
}
```

### `order.paid`

Membawa semua yang dibutuhkan consumer konfirmasi, e-tiket dan rekap, jadi mereka tidak perlu membaca tabel order.

```json
{
  "version": 1,
  "order_id": "6f1c…",
  "user_id": "a3d0…",
  "user_email": "buyer@example.com",
  "items": [{
    "event_id": "1b7e…", "event_name": "Konser Akhir Tahun",
    "category_id": "5d40…", "category_name": "CAT 1",
    "qty": 2, "unit_price_idr": 750000
  }],
  "amount": 1500000,
  "payment_ref": "pay_8c1f…",
  "paid_at": "2026-12-16T15:03:12Z"
}
```

### `order.failed`

```json
{
  "version": 1,
  "order_id": "6f1c…",
  "user_id": "a3d0…",
  "reservation_id": "c9e2…",
  "items": [{ "event_id": "…", "event_name": "…", "category_id": "…", "category_name": "…", "qty": 2, "unit_price_idr": 750000 }],
  "amount": 1500000,
  "payment_ref": "pay_8c1f…"
}
```

### `order.expired`

```json
{
  "version": 1,
  "order_id": "6f1c…",
  "user_id": "a3d0…",
  "reservation_id": "c9e2…",
  "items": [{ "event_id": "…", "event_name": "…", "category_id": "…", "category_name": "…", "qty": 2, "unit_price_idr": 750000 }],
  "amount": 1500000,
  "pay_before": "2026-12-16T15:15:00Z"
}
```

## Kode

| Bagian | Lokasi |
|---|---|
| `outbox.Add`, `outbox.Event`, `ErrDuplicateEvent` | `internal/outbox/outbox.go` |
| Tipe event dan payload versi 1 | `internal/order/events.go` |
| Penulisan di checkout / webhook / sweeper | `internal/order/checkout.go`, `webhook.go`, `sweeper.go` |
| Aturan database | `migrations/000007_outbox_order_events.up.sql` |
| Bukti | `internal/order/outbox_integration_test.go`, `internal/outbox/outbox_integration_test.go`, `internal/order/events_test.go` |
