# Desain Alur Reservasi, State Machine & Edge Cases

Dokumen ini menjadi kontrak desain sebelum implementasi reservasi (`RIZ-16` s.d. `RIZ-20`). Keputusan pemilihan mekanisme stok dan konsistensi lintas Redis–PostgreSQL didokumentasikan pada [ADR-002](../adr/002-stok-atomik-di-redis.md).

---

## 1. Reservation State Machine

```mermaid
stateDiagram-v2
    [*] --> HELD : POST /v1/reservations (Redis Lua reserve + DB insert)
    HELD --> CONVERTED : POST /v1/checkout (W3-02, satu transaksi DB bersama insert order)
    HELD --> RELEASED : DELETE /v1/reservations/{id} oleh pemilik
    HELD --> EXPIRED : Sweeper job (expires_at < now())
    CONVERTED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

### Tabel Transisi State Reservasi

| Current State | Trigger | Preconditions | Side Effects | Resulting State | Failure Behavior |
|---|---|---|---|---|---|
| *(none)* | `POST /v1/reservations` | User terautentikasi; `X-Queue-Token` sah milik user untuk event ini dan belum dipakai (waiting room W5-01, [desain](waiting-room.md)); event `PUBLISHED` & dalam sale window; `1 <= qty <= 4`; user belum punya reservasi `HELD` di event ini; Redis lock per `(user, event)` diperoleh; stok Redis `>= qty` | Kurangi `stock:{category_id}` via Lua; insert row `HELD` (`expires_at = now_utc + RESERVATION_TTL`); set key `resv:{id}` TTL; lepas lock via compare-and-delete | `HELD` | Jika DB insert gagal setelah Redis reserve → jalankan compensating `StockStore.Release` dan kembalikan error (`409` jika `uq_reservations_user_event_held`, selain itu `500`). |
| `HELD` | `DELETE /v1/reservations/{id}` | Pemanggil adalah pemilik `reservation.user_id`; row masih berstatus `HELD` | Atomic `UPDATE ... WHERE id=$1 AND user_id=$2 AND status='HELD' SET status='RELEASED', released_at=now()`; lalu idempotent Redis Lua release dengan guard `released:{resv_id}` & batas `quota`; hapus `resv:{id}` | `RELEASED` | Jika `user_id` tidak cocok → `404`/`403` tanpa mutasi. Jika sudah bukan `HELD` → `409 Conflict`, stok tidak dikembalikan lagi. |
| `HELD` | Sweeper tick (`W1-08`) | `status = 'HELD' AND expires_at < now()` dikunci via `FOR UPDATE SKIP LOCKED` | Update status `EXPIRED` & `released_at = now()` lalu commit DB; setelah commit jalankan idempotent Redis Lua release (`released:{resv_id}` `SET NX` + `INCRBY` capped at `quota`) | `EXPIRED` | Jika commit DB gagal → stok Redis tidak diubah (akan dicoba ulang pada putaran berikutnya). Jika proses crash setelah commit sebelum release Redis → rekonsiliasi (`W3-05`) / retry idempoten menjaga tidak terjadi double release. |
| `HELD` | `POST /v1/checkout` (`W3-02`) | Baris dikunci `SELECT ... WHERE id = $1 AND user_id = $2 FOR UPDATE` (reservasi milik user lain tidak terlihat → `404`); `status = 'HELD'` dan `expires_at > now` dicek di bawah lock | Insert `orders` (`PENDING_PAYMENT`, `reservation_id UNIQUE`, total = harga kategori dari DB × qty, `pay_before = now + 15m`) + `order_items`, update reservasi `CONVERTED`, commit. **Stok Redis tidak diubah** (tetap ditahan order); `sold` baru naik saat webhook `PAID` (`W3-04`). Setelah commit: minta payment intent ke gateway dan simpan `payment_ref` | `CONVERTED` | Rollback penuh bila gagal di dalam transaksi. Expired → `410 RESERVATION_EXPIRED`, tidak ada order. Order sudah ada (key berbeda) → `409 ORDER_ALREADY_EXISTS`. Gateway gagal setelah commit → `502`, order tetap `PENDING_PAYMENT` tanpa `payment_ref`; retry dengan `Idempotency-Key` yang sama melanjutkan order tersebut. Outbox ditambahkan di `W4-02`. |
| `CONVERTED` / `RELEASED` / `EXPIRED` | Semua trigger mutasi | State terminal | Tidak ada mutasi diperbolehkan | *(unchanged)* | Tolak transisi ilegal (`ErrInvalidTransition` / `409 Conflict`). |

---

## 2. Order State Machine

> Lifecycle order yang lahir dari state `CONVERTED` di atas. `PENDING_PAYMENT` dan `EXPIRED` diimplementasikan di `W3-02`; transisi webhook `PAID`, `FAILED`, dan `PAID_AFTER_EXPIRY` di `W3-04` (`POST /v1/webhooks/payment`).

```mermaid
stateDiagram-v2
    [*] --> PENDING_PAYMENT : POST /v1/checkout dari reservasi HELD (W3-02)
    PENDING_PAYMENT --> PAID : Webhook PAID terverifikasi HMAC, sold += qty (W3-04)
    PENDING_PAYMENT --> FAILED : Webhook FAILED, stok kembali ke Redis (W3-04)
    PENDING_PAYMENT --> EXPIRED : pay_before lewat, order expiry sweeper (W3-02)
    EXPIRED --> PAID_AFTER_EXPIRY : Webhook PAID terlambat, refund diperlukan (W3-04)
    PAID --> [*]
    FAILED --> [*]
    PAID_AFTER_EXPIRY --> [*]
```

Order dianggap kedaluwarsa saat sweeper menandainya `EXPIRED`, bukan saat `pay_before` lewat. Webhook `PAID` yang
mengunci order lebih dulu (sweeper memakai `SKIP LOCKED` sehingga melewatinya) tetap menghasilkan `PAID`, karena stok
order itu belum dikembalikan. Begitu sweeper sudah commit `EXPIRED` dan mengembalikan stok, pembayaran tidak boleh
lagi menjual tiket (bisa oversell), sehingga order menjadi `PAID_AFTER_EXPIRY`.

| Current State | Trigger | Side Effects | Resulting State |
|---|---|---|---|
| *(none)* | `POST /v1/checkout` | Lihat baris `HELD → CONVERTED` di tabel reservasi; stok tetap ditahan | `PENDING_PAYMENT` |
| `PENDING_PAYMENT` | Order expiry sweeper (`cmd/worker`, tiap `SWEEPER_INTERVAL`) | `SELECT ... WHERE status = 'PENDING_PAYMENT' AND pay_before < now FOR UPDATE OF o SKIP LOCKED`, update `EXPIRED`, commit; lalu `release_once.lua` dengan marker `released:{reservation_id}` mengembalikan `qty` ke `stock:{category_id}` tepat sekali | `EXPIRED` |
| `PENDING_PAYMENT` | Webhook `PAID` | Dalam satu transaksi: `sold = sold + qty WHERE sold + qty <= quota`, update `PAID` + `paid_at`. Redis tidak berubah (stok yang ditahan berubah menjadi terjual) | `PAID` |
| `PENDING_PAYMENT` | Webhook `PAID`, tetapi `sold + qty > quota` | Hanya mungkin bila Redis pernah over-alokasi (C9). Tidak ada yang dijual; `payment_ref` disimpan, log `ERROR`, outcome `REFUND_REQUIRED`. Order tetap menunggu dan akhirnya `EXPIRED` | `PENDING_PAYMENT` |
| `PENDING_PAYMENT` | Webhook `FAILED` | Update `FAILED`, commit; lalu `release_once.lua` (`released:{reservation_id}`) mengembalikan stok tepat sekali | `FAILED` |
| `EXPIRED` | Webhook `PAID` (terlambat) | Update `PAID_AFTER_EXPIRY` + `paid_at`; `sold` dan Redis tidak berubah; log `WARN` untuk refund | `PAID_AFTER_EXPIRY` |
| `FAILED` | Webhook `PAID` | Tidak berubah; log `ERROR`, outcome `REFUND_REQUIRED` | `FAILED` |
| `PAID` / `PAID_AFTER_EXPIRY` / `FAILED` / `EXPIRED` | Webhook lain (`FAILED` setelah `PAID`, `PAID` kedua, `FAILED` setelah `EXPIRED`, dst.) | Tidak berubah; outcome `IGNORED` | *(unchanged)* |

**Pemrosesan webhook (`POST /v1/webhooks/payment`, `internal/order/webhook*.go`).** Tidak memakai JWT maupun
`Idempotency-Key`; autentikasinya HMAC.

1. Body dibaca mentah (maks 64 KiB → `413`), `X-Signature` diverifikasi atas body itu dengan `hmac.Equal`, dan
   `X-Timestamp` harus dalam ±5 menit. Gagal → `401 INVALID_SIGNATURE` tanpa detail; alasannya hanya di log `WARN`.
2. Payload divalidasi (`event_id`, `payment_ref` ≤ 128 karakter, `order_id` UUID, `status` `PAID|FAILED`,
   `amount > 0`). Gagal → `400 INVALID_PAYLOAD`, tidak ada yang dicatat.
3. Satu transaksi: `INSERT processed_webhooks ... ON CONFLICT (event_id) DO NOTHING`. Nol baris → sudah diproses,
   jawab `200 {"status":"duplicate"}`. Delivery paralel dengan `event_id` sama menunggu insert pertama lalu konflik.
4. Order dikunci `FOR UPDATE OF o` lewat `payment_ref`; bila belum tersimpan (webhook lebih cepat daripada checkout,
   C5), lewat `order_id` yang ditandatangani.
5. Payload tetap dicocokkan dengan database walau bertanda tangan: `order_id`, `payment_ref`, dan `amount` harus sama
   dengan order. Beda → outcome `MISMATCH` (log `ERROR`), order tidak berubah. Order tidak ada → `UNKNOWN_ORDER`.
6. Transisi sesuai tabel di atas, outcome disimpan di `processed_webhooks.outcome`, commit. Stok untuk `FAILED`
   dikembalikan ke Redis setelah commit; kegagalan Redis hanya di-log dan diperbaiki rekonsiliasi (`W3-05`).
7. Semua hasil yang ter-commit dijawab `200 {"event_id","status":"processed","outcome"}` agar gateway berhenti
   retry. Error database → `500`, tidak ada yang ter-commit, gateway mengirim ulang.

Checkout yang kalah cepat dari webhook (C5) memeriksa ulang order: bila `payment_ref`-nya sama dengan intent, checkout
mengembalikan order itu (status bisa sudah `PAID`), bukan `409`.

---

## 3. Sequence Diagram Alur Reservasi & Siklus Hidup

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API as HTTP API (cmd/api)
    participant Redis as Redis (Lua + Lock)
    participant PG as PostgreSQL (SoR)
    participant Sweeper as Sweeper Worker (cmd/worker)

    Note over User,PG: Alur 1: Reservasi Baru (Implemented W1-06 / W1-07)
    User->>API: POST /v1/reservations (Bearer JWT, category_id, qty)
    API->>API: Validasi JWT, qty (1..4), sale window event
    API->>Redis: SET lock:resv:{user}:{event} <token> NX PX 5000
    alt Lock gagal (spam paralel)
        Redis-->>API: nil
        API-->>User: 409 RESERVATION_IN_PROGRESS
    end
    API->>PG: Cek active HELD reservation (user_id, event_id)
    alt Sudah punya HELD
        API->>Redis: Lua compare-and-delete lock
        API-->>User: 409 ALREADY_RESERVED
    end
    API->>Redis: EVALSHA reserve.lua (stock:{category_id}, qty)
    alt Stok < qty (-1)
        Redis-->>API: -1
        API->>Redis: Lua compare-and-delete lock
        API-->>User: 409 SOLD_OUT
    end
    API->>PG: INSERT reservations (status='HELD', expires_at=now+10m)
    alt DB insert gagal
        API->>Redis: Compensating EVALSHA release.lua (kembalikan qty, cap quota)
        API->>Redis: Lua compare-and-delete lock
        API-->>User: 409 / 500
    else DB insert sukses
        API->>Redis: SET resv:{id} 1 EX 600
        API->>Redis: Lua compare-and-delete lock
        API-->>User: 201 Created (reservation id, qty, total_idr, expires_at)
    end

    Note over Sweeper,PG: Alur 2: Auto-Release Expired (Implemented W1-08)
    loop Ticker setiap interval
        Sweeper->>PG: BEGIN; SELECT ... WHERE status='HELD' AND expires_at < now() LIMIT 100 FOR UPDATE SKIP LOCKED
        Sweeper->>PG: UPDATE status='EXPIRED', released_at=now(); COMMIT
        loop Per reservasi expired
            Sweeper->>Redis: EVALSHA release_once.lua (stock:{cat}, released:{resv_id}, qty, quota)
        end
    end

    Note over User,PG: Alur 3: Checkout (Implemented W3-02)
    participant GW as Payment Gateway (paysim, W3-03)
    User->>API: POST /v1/checkout (Bearer JWT, Idempotency-Key, reservation_id)
    API->>PG: idempotency_keys: INSERT ... ON CONFLICT DO NOTHING (IN_PROGRESS)
    API->>PG: BEGIN; SELECT reservation WHERE id AND user_id FOR UPDATE
    alt Tidak ada / milik user lain
        API-->>User: 404 NOT_FOUND
    else EXPIRED atau expires_at <= now
        API-->>User: 410 RESERVATION_EXPIRED (rollback, tidak ada order)
    else Sudah CONVERTED (key berbeda)
        API-->>User: 409 ORDER_ALREADY_EXISTS
    end
    API->>PG: INSERT orders (PENDING_PAYMENT, pay_before) + order_items; UPDATE reservation CONVERTED; COMMIT
    Note over API,GW: Panggilan HTTP keluar hanya SETELAH commit (tidak ada lock DB yang ditahan)
    API->>GW: POST /intents (order_id, amount, callback_url), timeout PAYMENT_TIMEOUT
    alt Gateway gagal / timeout
        API-->>User: 502 PAYMENT_GATEWAY_UNAVAILABLE (key dilepas; retry key sama melanjutkan order)
    else Sukses
        API->>PG: UPDATE orders SET payment_ref
        API->>PG: idempotency_keys: COMPLETED + simpan respons
        API-->>User: 201 (order_id, status, amount, payment_ref, pay_before)
    end

    Note over Sweeper,Redis: Alur 4: Order kedaluwarsa (Implemented W3-02)
    loop Ticker setiap SWEEPER_INTERVAL
        Sweeper->>PG: BEGIN; SELECT orders WHERE PENDING_PAYMENT AND pay_before < now FOR UPDATE OF o SKIP LOCKED
        Sweeper->>PG: UPDATE status='EXPIRED'; COMMIT
        Sweeper->>Redis: EVALSHA release_once.lua (stock:{cat}, released:{reservation_id}, qty, quota)
    end

    Note over GW,Redis: Alur 5: Webhook pembayaran (Implemented W3-04)
    GW->>API: POST /v1/webhooks/payment (X-Timestamp, X-Signature, raw body)
    API->>API: Verifikasi HMAC + timestamp ±5 menit (gagal → 401)
    API->>PG: BEGIN; INSERT processed_webhooks ON CONFLICT (event_id) DO NOTHING
    alt event_id sudah ada
        API->>PG: COMMIT
        API-->>GW: 200 {"status":"duplicate"}
    else Event baru
        API->>PG: SELECT order FOR UPDATE OF o (payment_ref, fallback order_id)
        alt PENDING_PAYMENT + PAID
            API->>PG: UPDATE ticket_categories SET sold = sold + qty WHERE sold + qty <= quota
            API->>PG: UPDATE orders SET status='PAID', paid_at
        else PENDING_PAYMENT + FAILED
            API->>PG: UPDATE orders SET status='FAILED'
        else EXPIRED + PAID
            API->>PG: UPDATE orders SET status='PAID_AFTER_EXPIRY', paid_at
        end
        API->>PG: UPDATE processed_webhooks SET outcome; COMMIT
        opt FAILED
            API->>Redis: EVALSHA release_once.lua (stock:{cat}, released:{reservation_id}, qty, quota)
        end
        API-->>GW: 200 {"status":"processed","outcome"}
    end
```

---

## 4. Daftar Edge Cases & Penanganan

Test berawalan `TestCheckout_`, `TestWebhook_`, dan `TestFlashSale_` adalah suite end-to-end `test/e2e` (`make test-e2e`,
`RIZ-26`): API asli lewat HTTP (`httptest.NewServer`, dirangkai `internal/app` sama seperti `cmd/api`), payment
simulator yang mengirim webhook bertanda tangan, dan loop worker asli, di atas PostgreSQL + Redis Testcontainers. Setiap
test diakhiri cek invariant `sold + stok Redis + HELD + PENDING_PAYMENT = quota`.

| # | Kasus Edge Case | Cara Penanganan | Cakupan Test |
|---|---|---|---|
| 1 | **Double klik / spam paralel dari user yang sama** | Redis lock `SET lock:resv:{user}:{event} <token> NX PX 5000` (compare-and-delete) + partial unique index DB `uq_reservations_user_event_held` menjamin hanya 1 reservasi `HELD` berhasil; request lain mendapat `409`. | `[x]` `TestConcurrentSameUser50GoroutinesOnlyOneSucceeds` (`RIZ-17`, `RIZ-19`) |
| 2 | **TTL habis tepat saat user checkout** | Checkout (`W3-02`) mengunci baris reservasi `FOR UPDATE` dan mengecek ulang `status = 'HELD' AND expires_at > now` di bawah lock; sweeper memakai `SKIP LOCKED` sehingga melewati baris yang sedang di-checkout. Siapa pun yang mengunci lebih dulu menang: checkout → `CONVERTED`, atau sweeper → `EXPIRED` dan checkout mendapat `410`. | `[x]` `TestIntegrationCheckoutVsSweeperRaceExactlyOneWins`, `TestIntegrationCheckoutRaceDeterministicOrderings` (`RIZ-22`); e2e di `W3-06` (planned); e2e: `TestCheckout_ExpiredReservation_Returns410` (`RIZ-26`) |
| 3 | **Webhook pembayaran dobel** | `processed_webhooks.event_id` PRIMARY KEY di transaksi yang sama dengan perubahan order: delivery kedua (berurutan maupun paralel) mendapat `200 duplicate` tanpa efek. Event berbeda untuk order yang sudah final tidak mengubah apa pun karena transisi dicek dari state order di bawah `FOR UPDATE` (`W3-04`). | `[x]` `TestIntegrationWebhookSameEventFiveTimesPaysOnce`, `TestIntegrationWebhookParallelDuplicatesSellExactlyOnce` (10 goroutine × 3 ronde), `TestIntegrationWebhookOutOfOrderEvents` (`RIZ-24`); e2e di `W3-06` (planned); e2e: `TestWebhook_Duplicate_MarksPaidOnce` (`RIZ-26`) |
| 4 | **Webhook pembayaran datang terlambat (setelah expired)** | Order `EXPIRED` (stok sudah kembali) + webhook `PAID` → `PAID_AFTER_EXPIRY` dengan `paid_at`, `sold` dan Redis tidak berubah sehingga tidak oversell; log `WARN` untuk refund. Balapan dengan sweeper: siapa yang mengunci order lebih dulu menang, keduanya konsisten (`W3-04`). | `[x]` `TestIntegrationWebhookPaidAfterExpiryIsFlaggedWithoutOverselling`, `TestIntegrationWebhookVsExpirySweeperRace`, `TestIntegrationSweeperSkipsOrderLockedByWebhook` (`RIZ-24`); e2e di `W3-06` (planned); e2e: `TestWebhook_PaidAfterOrderExpired_NoOversell` (`RIZ-26`) |
| 5 | **Redis restart / key stok hilang (`-2`)** | `reserve.lua` mengembalikan `-2`; key dibuat ulang `SET NX` ke `quota − sold − Σ HELD − Σ PENDING_PAYMENT` (bukan `quota − sold`, C8) oleh lazy warm-up reservasi, startup API/worker, dan job rekonsiliasi tiap `RECONCILE_INTERVAL` (1 menit) (`W3-05`, ADR-002 §7). | `[x]` `TestIntegrationReconcileRestoresDeletedKeyWithinInterval`, `TestIntegrationLazyWarmUpUsesExpectedStock` (`RIZ-25`), `TestReservationServiceEdgeCasesTableDriven/lazy_warmup_*` (`RIZ-16`, `RIZ-19`, `RIZ-25`) |
| 6 | **Worker / sweeper mati setelah commit DB tapi sebelum release Redis** | Commit DB dilakukan lebih dulu (sehingga tidak pernah ada stok dirilis tanpa status `EXPIRED`); release di Redis menggunakan Lua idempoten dengan marker `released:{resv_id}` (`SET NX` + TTL) sehingga retry/rekonsiliasi tidak menyebabkan double release. | `[x]` `TestSweeperSweepOnceDoesNotReleaseStockOnDBCommitError`, `TestConcurrentCancelAndSweepNoDoubleRelease` (`RIZ-18`, `RIZ-19`, `RIZ-20`) |
| 7 | **User meminta qty > batas per user (`qty > 4`) atau `qty <= 0`** | Ditolak di validasi input & domain service dengan `422 Unprocessable Entity` sebelum menyentuh Redis maupun PostgreSQL. | `[x]` `TestServiceReserveTableDriven`, `TestReservationHandlerHTTP` (`RIZ-17`, `RIZ-19`) |
| 8 | **Stok habis saat 1.000+ request serentak** | `reserve.lua` mengeksekusi cek `s < qty` dan `DECRBY` secara atomik dalam satu eksekusi single-threaded Redis; tepat kuota yang tersedia sukses dan sisanya menerima `409 SOLD_OUT`, stok tidak pernah negatif. | `[x]` `TestConcurrent100UsersVs10Tickets` (unit), `TestIntegrationAtomicReserve1000GoroutinesVs100Stock` (Redis asli) (`RIZ-16`, `RIZ-19`, `RIZ-20`); e2e: `TestFlashSale_ConcurrentBuyersHostileGateway_NoOversell` (`RIZ-26`) |
| 9 | **Insert PostgreSQL gagal setelah stok Redis terpotong** | Compensating action langsung memanggil `StockStore.Release` (dengan cap `<= quota`) agar stok tidak bocor. Kegagalan kompensasi dicatat di error log terstruktur untuk rekonsiliasi. | `[x]` `TestServiceReserveCompensatesRedisOnDBError`, `TestReservationServiceEdgeCasesTableDriven` (`RIZ-17`, `RIZ-19`) |
| 10 | **Dua instance sweeper berjalan bersamaan** | Query sweeper memakai `FOR UPDATE SKIP LOCKED` agar tiap baris expired hanya diklaim 1 worker, ditambah guard idempoten `released:{resv_id}` di Lua untuk mencegah double increment stok. | `[x]` `TestIntegrationSweeperTwoParallelInstances200Expired` (`RIZ-18`, `RIZ-20`) |
| 11 | **Checkout dobel (double submit / key berbeda / paralel)** | Key sama → middleware idempotency (`W3-01`) me-replay respons; key berbeda → reservasi sudah `CONVERTED` di bawah lock → `409 ORDER_ALREADY_EXISTS`; `orders.reservation_id UNIQUE` menjadi pertahanan terakhir. | `[x]` `TestIntegrationCheckoutParallelDifferentKeysCreateOneOrder`, `TestIntegrationCheckoutSameKeyIsReplayedNotRepeated`, `TestCheckoutConcurrentDifferentKeysProduceExactlyOneOrder` (`RIZ-22`); e2e: `TestCheckout_DoubleSubmit_SameKey_CreatesOneOrder`, `TestCheckout_RetrySameKey_ReplaysResponseWithoutNewIntent`, `TestCheckout_DifferentKeysSameReservation_OneOrderRestConflict` (`RIZ-26`) |
| 12 | **Payment gateway mati / timeout setelah order di-commit** | HTTP client ber-timeout (`PAYMENT_TIMEOUT`) dipanggil setelah commit; API membalas `502` sehingga key idempotency dilepas; retry dengan key yang sama melanjutkan order yang sama (`checkout_key`), key lain tetap `409`. Bila tidak pernah dibayar, order kedaluwarsa dan stok kembali. Retry paralel dengan key yang sama: satu dieksekusi, sisanya `409 IDEMPOTENCY_IN_PROGRESS`. Proses crash setelah commit: key tertahan `IN_PROGRESS` sampai `IDEMPOTENCY_LOCK_TIMEOUT`, lalu retry dengan payload sama mengambil alih key dan melanjutkan order; request "zombie" dengan token lama tidak bisa menimpa hasilnya. Timeout dengan hasil tak diketahui: intent dikirim dengan `Idempotency-Key: <order_id>` sehingga retry mendapat `payment_ref` yang sama; simulator menghormati header itu (keputusan C6, `RIZ-23`). | `[x]` `TestIntegrationCheckoutGatewayDownThenSameKeyResumes`, `TestCheckoutPaymentFailureKeepsOrderAndSameKeyResumes`, `TestIntegrationAudit502IsNotStoredAndSameKeyRetryResumesSameOrder`, `TestIntegrationAuditConcurrentSameKeyRetriesAfter502`, `TestIntegrationAuditCrashAfterCommitRecoversWithSameKey`, `TestIntegrationAuditGatewayTimeoutWithUnknownOutcomeConverges` (`RIZ-22`) |
| 13 | **Order tidak dibayar sampai `pay_before`** | Order expiry sweeper (`FOR UPDATE OF o SKIP LOCKED`) → `EXPIRED`, commit, lalu `release_once.lua` dengan marker `released:{reservation_id}` sehingga dua worker paralel tidak mengembalikan stok dua kali. | `[x]` `TestIntegrationExpirySweeperExpiresUnpaidOrderAndReturnsStockOnce` (`RIZ-22`); e2e: `TestWebhook_PaidAfterOrderExpired_NoOversell` (worker asli meng-expire order) (`RIZ-26`) |
| 14 | **Webhook palsu, diubah, atau di-replay lama** | HMAC-SHA256 atas raw body, `hmac.Equal`, timestamp ±5 menit; ditolak `401` tanpa menyentuh database. Replay dalam jendela 5 menit ditangani dedup `event_id` (#3). | `[x]` `TestIntegrationWebhookBadSignatureOrStaleTimestampIs401`, `TestWebhookHandlerRejectsUnsignedRequests` (`RIZ-24`); e2e: `TestWebhook_ForgedSignature_Returns401` (`RIZ-26`) |
| 15 | **Webhook pembayaran gagal** | `FAILED` → order `FAILED`, lalu `release_once.lua` mengembalikan stok tepat sekali; event `FAILED` lain untuk order yang sama `IGNORED`. | `[x]` `TestIntegrationWebhookFailedReturnsStockOnce` (`RIZ-24`); e2e: `TestWebhook_Failed_ReturnsStock` (`RIZ-26`) |
| 16 | **Webhook datang sebelum checkout menyimpan `payment_ref`** (C5) | Order dicari lewat `order_id` bertanda tangan, `payment_ref` ditempel oleh webhook; checkout lalu mengembalikan order yang sudah `PAID`, bukan `409`. | `[x]` `TestIntegrationWebhookBeforePaymentRefIsStored`, `TestCheckoutWhenWebhookAlreadySettledTheOrder` (`RIZ-24`) |
| 17 | **Payload bertanda tangan tetapi tidak cocok dengan order** | `amount`, `order_id`, atau `payment_ref` beda → outcome `MISMATCH`, order tidak berubah; order tidak dikenal → `UNKNOWN_ORDER`. Keduanya tetap `200` dan tercatat untuk audit. | `[x]` `TestIntegrationWebhookMismatchAndUnknownOrder` (`RIZ-24`) |
| 18 | **`PAID` akan melampaui kuota** (Redis pernah over-alokasi, C9) | `sold = sold + qty WHERE sold + qty <= quota`; 0 baris → tidak ada penjualan, outcome `REFUND_REQUIRED`, log `ERROR`. `chk_ticket_categories_sold_bounds` tetap pertahanan terakhir. | `[x]` `TestIntegrationWebhookQuotaGuardNeverOversells`, `TestPaymentWebhookQuotaGuard` (`RIZ-24`) |
| 19 | **Counter Redis salah (bug kompensasi, edit manual)** | Job worker melapor (log `WARN` + `stock_discrepancies` `REPORTED`) tanpa mengubah apa pun. Admin memperbaiki lewat `POST /v1/admin/categories/{id}/reconcile?fix=true`: kelebihan langsung diturunkan, kekurangan dinaikkan hanya saat kategori sepi (`DEFERRED` bila tidak). Koreksi relatif (`adjust.lua`), satu rekonsiliasi per kategori (advisory lock). | `[x]` `TestIntegrationReconcileReportsDriftAndAdminFixesIt`, `TestIntegrationReconcileParallelFixesCorrectOnce` (`RIZ-25`) |
| 20 | **Rekonsiliasi berjalan bersamaan dengan reservasi** | Selisih dari pekerjaan berjalan selalu membuat Redis tampak di bawah `expected`; selisih harus sama di dua sampel, dan menaikkan counter butuh kategori sepi, sehingga rekonsiliasi tidak pernah membagikan unit dua kali. Redis di-flush di tengah traffic: total terjual tetap ≤ kuota (risiko sisa C9 ditahan oleh guard `sold + qty <= quota`). | `[x]` `TestIntegrationReconcileFixAlongsideReservationsDoesNotOverAllocate` (50 run fix vs ±400 reservasi + ±370 cancel; mutation test tanpa cek sepi gagal), `TestIntegrationReconcileRedisFlushDuringTrafficNeverOversells` (`RIZ-25`) |
