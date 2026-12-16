# Skema Database & ERD

Dokumen ini menjelaskan Entity-Relationship Diagram (ERD) dan keputusan desain skema PostgreSQL yang diterapkan pada migrasi `000002_init_schema`.

## Entity-Relationship Diagram

```mermaid
erDiagram
    users {
        uuid id PK
        text email UK
        text password_hash
        text role
        timestamptz created_at
    }

    events {
        uuid id PK
        text name
        text venue
        timestamptz starts_at
        timestamptz sale_starts_at
        timestamptz sale_ends_at
        text status
        timestamptz created_at
        timestamptz updated_at
    }

    ticket_categories {
        uuid id PK
        uuid event_id FK
        text name
        bigint price_idr
        int quota
        int sold
        timestamptz created_at
        timestamptz updated_at
    }

    reservations {
        uuid id PK
        uuid user_id FK
        uuid event_id FK
        uuid category_id FK
        int qty
        text status
        timestamptz expires_at
        timestamptz released_at
        timestamptz created_at
        timestamptz updated_at
    }

    orders {
        uuid id PK
        uuid user_id FK
        uuid reservation_id UK
        bigint total_idr
        text status
        text payment_ref UK
        int version
        timestamptz pay_before
        text checkout_key
        timestamptz paid_at
        timestamptz created_at
        timestamptz updated_at
    }

    order_items {
        uuid id PK
        uuid order_id FK
        uuid category_id FK
        int qty
        bigint unit_price_idr
    }

    idempotency_keys {
        uuid user_id PK
        text key PK
        text request_hash
        text status
        uuid lock_token
        timestamptz locked_at
        int response_code
        jsonb response_headers
        bytea response_body
        timestamptz created_at
    }

    processed_webhooks {
        text event_id PK
        text payment_ref
        uuid order_id
        text event_status
        text outcome
        timestamptz received_at
    }

    stock_discrepancies {
        uuid id PK
        uuid category_id FK
        int expected
        int actual
        int applied
        int quota
        int sold
        int held
        int pending_payment
        text action
        text source
        timestamptz detected_at
    }

    outbox_events {
        uuid id PK
        text aggregate_type
        uuid aggregate_id
        text event_type
        jsonb payload
        timestamptz created_at
        timestamptz published_at
    }

    events ||--o{ ticket_categories : "has"
    users ||--o{ reservations : "creates"
    events ||--o{ reservations : "scoped_to"
    ticket_categories ||--o{ reservations : "holds"
    users ||--o{ orders : "owns"
    reservations ||--o| orders : "converts_to"
    orders ||--o{ order_items : "contains"
    ticket_categories ||--o{ order_items : "references"
    users ||--o{ idempotency_keys : "scopes"
    orders ||--o{ processed_webhooks : "audited_by (tanpa FK)"
    ticket_categories ||--o{ stock_discrepancies : "reconciled_in"
```

## Keputusan Desain Skema

1. **Pertahanan terakhir oversell (`CHECK (sold >= 0 AND sold <= quota)`):**
   Walaupun operasi reservasi cepat menggunakan Redis Lua, PostgreSQL adalah sumber kebenaran final. Constraint `CHECK` di `ticket_categories` memastikan update bug atau race condition di level aplikasi tidak pernah bisa meloloskan `sold > quota` atau nilai negatif.
2. **Satu order per reservasi (`orders.reservation_id UNIQUE`):**
   Constraint `UNIQUE` pada `reservation_id` mencegah satu reservasi dikonversi menjadi lebih dari satu order ketika terjadi double-submit atau concurrent checkout.
3. **Nilai uang dalam integer Rupiah (`BIGINT`):**
   `price_idr`, `total_idr`, dan `unit_price_idr` disimpan sebagai `BIGINT` (bukan `FLOAT`/`DOUBLE`) untuk menghindari galat pembulatan biner pada perhitungan finansial, dengan constraint `>= 0`.
4. **Waktu selalu `TIMESTAMPTZ`:**
   Seluruh kolom waktu (`starts_at`, `sale_starts_at`, `sale_ends_at`, `expires_at`, `created_at`, `updated_at`, `published_at`) menggunakan `TIMESTAMPTZ` agar konsisten dalam UTC di seluruh instance aplikasi dan database.
5. **Satu reservasi aktif per user per event (`uq_reservations_user_event_held`):**
   Partial unique index `UNIQUE (user_id, event_id) WHERE status = 'HELD'` menjadi jaring pengaman di level database bila lock Redis terlewat saat terjadi request paralel dari user yang sama, namun tetap mengizinkan user membuat reservasi baru setelah reservasi lama berstatus `RELEASED` atau `EXPIRED`.
6. **Index sesuai pola akses kritis:**
   - `idx_reservations_status_expires_at (status, expires_at)`: mempercepat query sweeper `FOR UPDATE SKIP LOCKED` untuk mencari reservasi kadaluarsa.
   - `idx_outbox_events_unpublished (created_at) WHERE published_at IS NULL`: menjaga ukuran index outbox tetap kecil karena hanya mengindeks event yang belum terpublikasi.
   - `idx_events_status_sale_window (status, sale_starts_at, id)`: mendukung pagination katalog event yang stabil.
   - `idx_idempotency_keys_created_at (created_at)`: mendukung penghapusan key idempotency yang melewati TTL 24 jam (migrasi `000003`).
7. **State idempotency di database (`idempotency_keys`, migrasi `000003`):**
   Primary key `(user_id, key)` menjadi satu-satunya penjamin atomisitas klaim key; kolom `status` (`IN_PROGRESS`/`COMPLETED`), `lock_token` (kepemilikan), dan `locked_at` (deteksi stale) mendukung pemulihan setelah proses mati, sedangkan `response_body BYTEA` menyimpan respons byte-identik untuk replay. Detail pola ada di [design/idempotency.md](design/idempotency.md).
8. **Checkout & batas bayar (`orders.pay_before`, `orders.checkout_key`, migrasi `000004`):**
   `pay_before` adalah batas bayar order `PENDING_PAYMENT` (default `created_at + 15 menit`, `ORDER_PAYMENT_TTL`); setelah lewat, worker mengubah order menjadi `EXPIRED` dan mengembalikan stok ke Redis tepat sekali. `checkout_key` menyimpan `Idempotency-Key` request checkout yang membuat order, sehingga retry dengan key yang sama dapat melanjutkan order yang payment intent-nya gagal dibuat, sementara key berbeda selalu ditolak `409`. Partial index `idx_orders_pending_pay_before ON orders (pay_before) WHERE status = 'PENDING_PAYMENT'` mendukung query sweeper order `FOR UPDATE SKIP LOCKED`. Rollback `000004` hanya menghapus kedua kolom dan index; baris order tetap ada.
9. **Webhook pembayaran (`processed_webhooks`, `orders.paid_at`, status `PAID_AFTER_EXPIRY`, migrasi `000005`):**
   `processed_webhooks.event_id` PRIMARY KEY adalah gerbang dedup: baris dimasukkan dengan `ON CONFLICT DO NOTHING` di transaksi yang sama dengan perubahan order dan `sold`, sehingga satu event diterapkan tepat sekali walau dikirim berulang atau paralel. `outcome` (`PAID`, `FAILED`, `PAID_AFTER_EXPIRY`, `REFUND_REQUIRED`, `IGNORED`, `MISMATCH`, `UNKNOWN_ORDER`) mencatat hasilnya untuk audit dan refund. `order_id` sengaja **bukan** foreign key agar event untuk order yang tidak dikenal tetap tercatat; index `idx_processed_webhooks_order_id` mendukung pencarian per order. `orders.paid_at` diisi saat `PAID`/`PAID_AFTER_EXPIRY` (dari `paid_at` gateway, atau waktu proses). `PAID_AFTER_EXPIRY` menandai pembayaran yang datang setelah order `EXPIRED` dan stoknya kembali: tidak ada tiket yang dijual, refund diperlukan. Rollback `000005` memulihkan constraint status lama **lebih dulu**, sehingga gagal (tanpa mengubah apa pun) selama masih ada order `PAID_AFTER_EXPIRY`; order itu perlu keputusan refund sebelum rollback.
10. **Rekonsiliasi stok (`stock_discrepancies`, migrasi `000006`):** log audit setiap selisih antara `stock:{category_id}` di Redis dan nilai yang harus ada menurut PostgreSQL (`quota − sold − Σ HELD − Σ PENDING_PAYMENT`). Rincian `quota`, `sold`, `held`, `pending_payment` disimpan bersama `expected` agar selisih bisa dijelaskan kemudian. `actual` `NULL` berarti key hilang; `applied` adalah nilai yang ditulis ke Redis (`WARMED_UP`, `FIXED`). `action` (`REPORTED`, `FIXED`, `DEFERRED`, `WARMED_UP`) dan `source` (`startup`, `worker`, `admin`) dibatasi `CHECK`. Index `(category_id, detected_at DESC)` untuk riwayat per kategori. Rollback `000006` hanya menghapus riwayat ini. Lihat ADR-002 §7.
11. **Transactional outbox (`outbox_events`, migrasi `000007`):** tabelnya ada sejak `000002`, dipakai mulai W4-02. Setiap perubahan order (`order.created`, `order.paid`, `order.failed`, `order.expired`) menulis satu baris di **transaksi yang sama** lewat `outbox.Add(ctx, pgx.Tx, …)`, sehingga order dan event-nya commit atau rollback bersama. Partial unique index `uq_outbox_events_order_event (aggregate_id, event_type) WHERE aggregate_type = 'order'` menolak event kedua bertipe sama untuk satu order; penolakan itu membatalkan seluruh transaksi, termasuk perubahan order. `chk_outbox_events_payload_object` mewajibkan payload berupa objek JSON (`{"version": 1, …}`). Skema payload ada di [events.md](events.md). Rollback `000007` hanya melepas kedua aturan; baris outbox tetap ada.
12. **Relay outbox (`outbox_events.attempts`, `last_error`, migrasi `000008`):** relay (W4-03) mengklaim baris `published_at IS NULL` dengan `FOR UPDATE SKIP LOCKED` lewat `idx_outbox_events_unpublished`, lalu mengisi `published_at` setelah broker meng-confirm. Publish yang gagal menaikkan `attempts` (`CHECK attempts >= 0`) dan menyimpan `last_error` (≤ 500 karakter, tanpa kredensial) tanpa menyentuh `published_at`. Partial index `idx_outbox_events_published_at` mendukung penghapusan baris terkirim yang lebih tua dari `OUTBOX_RETENTION` (7 hari). Rollback `000008` hanya menghapus kedua kolom dan index; baris tetap.
13. **E-tiket (`processed_messages`, `tickets`, `ticket_emails`, `orders.confirmed_at`, migrasi `000009`):** consumer `order.paid` (W4-04). `processed_messages` (PK `consumer, message_id`) membuat consumer idempoten. `tickets` menyimpan satu baris per kursi: `UNIQUE (order_id, seq)` mencegah order yang sama ditiketkan dua kali, `uq_tickets_code` menjamin kode unik global, `chk_tickets_code_format` (`^[A-Z2-7]{16}$`) dan QR PNG (`BYTEA`, tidak kosong). `ticket_emails` (satu baris per order) mencatat penerima, `email_sent_at`, `attempts`, `last_error`, dan lease `claimed_until` sehingga hanya satu consumer yang mengirim pada satu waktu. `orders.confirmed_at` diisi consumer konfirmasi (keputusan C1, tanpa status baru); query order W3 ikut membaca kolom ini agar tetap memakai model `Order` yang sama. Rollback `000009` menghapus ketiga tabel dan kolom tersebut; order tetap.
14. **Rekap penjualan (`sales_summary`, migrasi `000010`):** read model W4-05, PK `(event_id, category_id)`, kolom `tickets_sold`, `revenue_idr`, `orders_count` (`CHECK` tidak negatif) dan `updated_at`. Hanya consumer `order.paid.report` yang menulis (increment idempoten lewat `processed_messages`). Migrasi mengisi awal dari order `PAID` tanpa event `order.paid`. `make verify-summary` membandingkannya dengan `orders`/`order_items`. Rollback `000010` menghapus tabel.
