# ADR-003: RabbitMQ (bukan Kafka) untuk Event Order, Retry & DLQ

- **Status:** Accepted
- **Tanggal:** 2026-12-16
- **Konteks Milestone:** `W4 · Queue, outbox, retry & DLQ` (`RIZ-27`)
- **Update 2026-12-16 (`RIZ-29`, W4-03):** relay outbox memakai polling publisher; CDC dicatat sebagai alternatif di §4.1.
- **Terkait:** ADR-001 (monolit modular, "Arah Async Queue (Planned W4)"), [`docs/messaging.md`](../messaging.md) (topologi)

---

## 1. Konteks

Setelah order dibayar (`order.paid`), ada pekerjaan yang lambat atau bisa gagal dan tidak boleh menahan respons
webhook pembayaran: membuat e-tiket dan mengirim email (W4-04), mengonfirmasi order, dan memperbarui rekap
penjualan (W4-05). Pekerjaan ini harus:

- tidak hilang walau worker mati di tengah proses (tujuan milestone W4);
- tidak dikerjakan dua kali walau pesan datang dobel (consumer idempotent);
- dicoba ulang dengan jeda bila gagal sementara, dan diparkir di Dead Letter Queue bila tetap gagal (W4-06).

Karakteristik beban proyek ini:

| Aspek | Kondisi |
|---|---|
| Volume | Ribuan order per war, bukan jutaan event per detik. Satu event `order.paid` per order. |
| Pola konsumsi | Beberapa consumer berbeda (konfirmasi, tiket, rekap) untuk event yang sama; tiap consumer = antrean kerja. |
| Kebutuhan replay | Replay **pesan yang gagal** (DLQ), bukan memutar ulang seluruh riwayat event. Riwayat permanen sudah ada di PostgreSQL (`orders`, `outbox_events`). |
| Ordering | Tidak dibutuhkan lintas order. Satu order hanya punya satu `order.paid`; consumer idempotent per `message_id`. |
| Operasional | Satu mesin dev / satu node, tim satu orang, Docker Compose. |

## 2. Keputusan

**RabbitMQ** (`rabbitmq:3.13.7-management-alpine`) dengan klien `github.com/rabbitmq/amqp091-go`, dibungkus paket
`internal/platform/mq`:

- Exchange `orders` (topic, routing key = tipe event), satu antrean kerja per consumer (`order.paid.confirm`,
  `order.paid.ticket`, `order.paid.report`), masing-masing dengan `x-dead-letter-exchange` ke `orders.dlx` (direct)
  dan DLQ sendiri (`<queue>.dlq`). Topologi dideklarasikan dari kode setiap kali API/worker (re)connect.
- **Publisher confirms**: `Publish` baru dianggap berhasil setelah broker meng-ack; nack atau channel tertutup =
  gagal, pemanggil mengulang (relay outbox W4-03).
- **Manual ack + prefetch 20**: pesan baru di-ack setelah handler selesai; handler gagal → `Nack(requeue=false)` →
  DLX → DLQ (tidak ada loop panas `requeue=true`). Pesan yang sedang diproses saat shutdown di-requeue, bukan
  di-DLQ-kan.
- **Reconnect dengan backoff + jitter** (250 ms → 10 s) lewat `NotifyClose` pada koneksi dan channel publish;
  consumer subscribe ulang otomatis. API tetap melayani saat RabbitMQ mati (checkout tidak butuh broker berkat
  outbox W4-02), jadi koneksi dibangun di latar belakang, bukan syarat startup.
- **Envelope JSON**: `id`, `type`, `occurred_at`, `payload`, `trace_id` (opsional); `id` juga dikirim sebagai
  AMQP `message_id` untuk deduplikasi consumer.

Jaminan pengiriman yang dipakai adalah **at-least-once + consumer idempotent**, bukan exactly-once.

## 3. Alternatif yang Ditolak

| Alternatif | Alasan ditolak untuk kasus ini |
|---|---|
| **Kafka** (log terpartisi) | Kekuatan Kafka (retensi log panjang, replay seluruh riwayat, throughput sangat tinggi, ordering per partisi) tidak dibutuhkan: riwayat sudah di PostgreSQL, volume kecil, ordering lintas order tidak penting. Yang dibutuhkan justru fitur antrean kerja: ack per pesan, DLQ, TTL untuk retry bertingkat. Di Kafka, retry/DLQ harus dibangun sendiri (topic retry + offset management), dan operasionalnya (broker + KRaft, partisi, consumer group rebalancing) lebih berat untuk satu node dev. |
| **Antrean di atas PostgreSQL saja** (`FOR UPDATE SKIP LOCKED`) | Dipakai untuk relay outbox (W4-03), tetapi sebagai antrean consumer akan memindahkan beban polling ke database utama saat war dan tidak memberi fan-out, TTL, atau DLQ bawaan. |
| **Redis Streams** | Ada consumer group dan ack, tetapi DLQ dan retry bertingkat harus dibuat manual, dan durability bergantung pada konfigurasi persistence Redis yang di proyek ini diperlakukan sebagai cache stok (ADR-002). |
| **Plugin delayed message** RabbitMQ | Ditunda ke W4-06; retry bertingkat cukup dengan antrean TTL + dead-letter (fitur inti, tanpa plugin). |

## 4. Konsekuensi

### Positif
- Retry bertingkat (TTL + DLX) dan DLQ memakai fitur inti broker; management UI (port 15672) memperlihatkan
  antrean, laju pesan, dan isi DLQ tanpa tooling tambahan.
- Fan-out satu event ke beberapa consumer independen cukup dengan binding; consumer gagal tidak mengganggu yang lain.
- Klien tahan putus: restart broker dipulihkan otomatis (diuji `TestIntegrationReconnectAfterBrokerRestart` dan
  manual dengan `docker restart warticket-rabbitmq`).

### Negatif & trade-off
- Pesan yang sudah di-ack hilang dari broker; tidak ada replay riwayat. Sumber kebenaran tetap PostgreSQL, dan
  pemulihan dari kehilangan broker total dilakukan dengan menerbitkan ulang dari `outbox_events` (W4-03).
- At-least-once: duplikat mungkin (relay mati setelah publish sebelum commit, redelivery setelah crash consumer).
  Setiap consumer wajib idempotent (`processed_messages`, W4-04).
- Antrean classic single node di dev. Untuk produksi multi-node pakai **quorum queues** (replikasi Raft,
  `x-delivery-limit`); deklarasi antrean perlu diubah ke `x-queue-type: quorum` dengan nama baru karena argumen
  antrean yang sudah ada tidak bisa diubah.
- Pesan tanpa binding (mis. `order.created` sebelum ada consumernya) di-confirm lalu dibuang broker; itu disengaja,
  event tetap tercatat di `outbox_events`.

### 4.1 Relay outbox: polling publisher, bukan CDC (W4-03)

Event order ditulis ke `outbox_events` di transaksi yang sama dengan perubahan order (W4-02). Relay di worker
mengklaim baris belum terkirim dengan `FOR UPDATE SKIP LOCKED`, menerbitkannya dengan publisher confirms, lalu
mengisi `published_at`.

| Alternatif | Keputusan |
|---|---|
| **Polling publisher** (dipilih) | Hanya butuh PostgreSQL dan worker yang sudah ada. Latensi = interval polling (500 ms, terukur < 1 s). Beban: satu query berindeks parsial per 500 ms per relay. |
| **CDC / transaction log tailing** (Debezium + logical replication) | Latensi lebih rendah dan tanpa polling, tetapi menambah Kafka Connect/Debezium, replication slot yang harus dipantau (WAL menumpuk bila slot macet), dan operasional yang tidak sebanding untuk satu node dev. Masuk akal bersama Kafka (§5 butir 4). |
| **`LISTEN/NOTIFY`** untuk membangunkan relay | Opsional; ditunda karena polling sudah memenuhi target dan NOTIFY butuh koneksi khusus. Mudah ditambahkan tanpa mengubah kontrak. |

### 4.2 Retry: antrean delay ber-TTL, bukan plugin delayed message (W4-06)

| Alternatif | Keputusan |
|---|---|
| **Antrean delay per level + TTL + dead-letter balik** (dipilih) | Fitur inti RabbitMQ, tanpa plugin. Satu antrean per (antrean kerja, delay); semua pesan di satu antrean punya delay yang sama (± jitter ≤ 20%), jadi TTL per pesan tidak terhalang pesan di depannya lebih dari jitter itu. Kembali lewat `requeue.<antrean>` agar hanya consumer asal yang menerima ulang. |
| Plugin `rabbitmq_delayed_message_exchange` | Satu exchange untuk delay bebas, tetapi plugin pihak ketiga harus dipasang di setiap broker, dan pesan tertunda tidak direplikasi/kurang tahan restart. Tidak sepadan untuk tiga level delay. |
| `Nack(requeue=true)` | Ditolak: pesan kembali seketika → loop panas yang memakan CPU dan menyumbat antrean. |
| Retry di dalam handler (sleep) | Ditolak: memblokir consumer selama delay dan hilang bila proses mati. |

Konsekuensi: delay yang bisa dipakai terbatas pada daftar `MQ_RETRY_DELAYS` (antrean dideklarasikan dari daftar
itu); mengubahnya membuat antrean baru. Retry dan DLQ tetap at-least-once: pesan bisa ganda, consumer wajib idempoten.

## 5. Kapan Pindah ke Kafka

Pertimbangkan Kafka (atau Redpanda) bila salah satu ini terjadi:

1. Event perlu dibaca ulang dari awal oleh consumer baru (event sourcing, analitik, membangun ulang read model)
   dan menerbitkan ulang dari PostgreSQL tidak lagi praktis.
2. Throughput naik ke puluhan ribu event per detik secara berkelanjutan, atau banyak tim mengonsumsi stream yang sama.
3. Ordering per kunci (mis. semua event satu order) menjadi syarat, sehingga partisi berdasarkan `order_id` dibutuhkan.
4. Dibutuhkan CDC (Debezium) dari PostgreSQL sebagai pengganti relay polling.

## 6. Referensi

- RabbitMQ docs: Publisher Confirms; Consumer Acknowledgements and Publisher Confirms; Dead Letter Exchanges; Quorum Queues.
- `github.com/rabbitmq/amqp091-go` README (channel tidak thread-safe, `NotifyClose`).
- Martin Kleppmann, *Designing Data-Intensive Applications*, bab 11 (log-based vs message broker).
