# Desain Alur Reservasi, State Machine & Edge Cases

Dokumen ini menjadi kontrak desain sebelum implementasi reservasi (`RIZ-16` s.d. `RIZ-20`). Keputusan pemilihan mekanisme stok dan konsistensi lintas Redis–PostgreSQL didokumentasikan pada [ADR-002](../adr/002-stok-atomik-di-redis.md).

---

## 1. Reservation State Machine

```mermaid
stateDiagram-v2
    [*] --> HELD : POST /v1/reservations (Redis Lua reserve + DB insert)
    HELD --> CONVERTED : Checkout berhasil (W3-02, dalam transaksi DB)
    HELD --> RELEASED : DELETE /v1/reservations/{id} oleh pemilik
    HELD --> EXPIRED : Sweeper job (expires_at < now())
    CONVERTED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

### Tabel Transisi State Reservasi

| Current State | Trigger | Preconditions | Side Effects | Resulting State | Failure Behavior |
|---|---|---|---|---|---|
| *(none)* | `POST /v1/reservations` | User terautentikasi; event `PUBLISHED` & dalam sale window; `1 <= qty <= 4`; user belum punya reservasi `HELD` di event ini; Redis lock per `(user, event)` diperoleh; stok Redis `>= qty` | Kurangi `stock:{category_id}` via Lua; insert row `HELD` (`expires_at = now_utc + RESERVATION_TTL`); set key `resv:{id}` TTL; lepas lock via compare-and-delete | `HELD` | Jika DB insert gagal setelah Redis reserve → jalankan compensating `StockStore.Release` dan kembalikan error (`409` jika `uq_reservations_user_event_held`, selain itu `500`). |
| `HELD` | `DELETE /v1/reservations/{id}` | Pemanggil adalah pemilik `reservation.user_id`; row masih berstatus `HELD` | Atomic `UPDATE ... WHERE id=$1 AND user_id=$2 AND status='HELD' SET status='RELEASED', released_at=now()`; lalu idempotent Redis Lua release dengan guard `released:{resv_id}` & batas `quota`; hapus `resv:{id}` | `RELEASED` | Jika `user_id` tidak cocok → `404`/`403` tanpa mutasi. Jika sudah bukan `HELD` → `409 Conflict`, stok tidak dikembalikan lagi. |
| `HELD` | Sweeper tick (`W1-08`) | `status = 'HELD' AND expires_at < now()` dikunci via `FOR UPDATE SKIP LOCKED` | Update status `EXPIRED` & `released_at = now()` lalu commit DB; setelah commit jalankan idempotent Redis Lua release (`released:{resv_id}` `SET NX` + `INCRBY` capped at `quota`) | `EXPIRED` | Jika commit DB gagal → stok Redis tidak diubah (akan dicoba ulang pada putaran berikutnya). Jika proses crash setelah commit sebelum release Redis → rekonsiliasi (`W3-05`) / retry idempoten menjaga tidak terjadi double release. |
| `HELD` | Checkout (`Planned W3-02`) | Pemilik valid; `status = 'HELD'` dan `expires_at > now()` dicek ulang di dalam transaksi DB `FOR UPDATE` | Update status `CONVERTED`, insert `orders` (`reservation_id UNIQUE`) + `order_items` + `outbox_events`, `IncrementSold` dalam 1 transaksi DB | `CONVERTED` | Rollback penuh transaksi DB; jika sudah expired → tolak `409 RESERVATION_EXPIRED`. |
| `CONVERTED` / `RELEASED` / `EXPIRED` | Semua trigger mutasi | State terminal | Tidak ada mutasi diperbolehkan | *(unchanged)* | Tolak transisi ilegal (`ErrInvalidTransition` / `409 Conflict`). |

---

## 2. Order State Machine (Desain Terencana W3–W4)

> Bagian ini mendokumentasikan lifecycle order yang terhubung dengan state `CONVERTED` di atas; implementasi checkout/payment berada di milestone **W3** (`RIZ-21` s.d. `RIZ-26`).

```mermaid
stateDiagram-v2
    [*] --> PENDING_PAYMENT : Checkout dari reservasi HELD (W3-02)
    PENDING_PAYMENT --> PAID : Webhook pembayaran sukses terverifikasi HMAC (W3-04)
    PENDING_PAYMENT --> FAILED : Webhook pembayaran gagal (W3-04)
    PENDING_PAYMENT --> EXPIRED : Batas bayar habis (W3)
    PAID --> [*]
    FAILED --> [*]
    EXPIRED --> [*]
```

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

    Note over User,PG: Alur 3: Checkout -> Webhook -> Queue (Planned W3-W4)
    User->>API: POST /v1/checkout (Idempotency-Key) [Planned W3]
    API->>PG: TX: lock reservation, cek expires_at, CONVERTED + orders + outbox [Planned W3-W4]
```

---

## 4. Daftar Edge Cases & Penanganan

| # | Kasus Edge Case | Cara Penanganan | Cakupan Test |
|---|---|---|---|
| 1 | **Double klik / spam paralel dari user yang sama** | Redis lock `SET lock:resv:{user}:{event} <token> NX PX 5000` (compare-and-delete) + partial unique index DB `uq_reservations_user_event_held` menjamin hanya 1 reservasi `HELD` berhasil; request lain mendapat `409`. | `[x]` `TestConcurrentSameUser50GoroutinesOnlyOneSucceeds` (`RIZ-17`, `RIZ-19`) |
| 2 | **TTL habis tepat saat user checkout** | Checkout (`W3-02`) wajib mengunci baris reservasi `FOR UPDATE` dalam transaksi DB dan mengecek ulang `status = 'HELD' AND expires_at > now()`; jika sweeper lebih dulu memindahkannya ke `EXPIRED`, checkout gagal `409`. | `[ ]` `W3-06` (planned) |
| 3 | **Webhook pembayaran dobel** | Update status order bersifat idempoten memakai `payment_ref UNIQUE` dan cek state `PENDING_PAYMENT -> PAID` (`W3-04`). | `[ ]` `W3-06` (planned) |
| 4 | **Webhook pembayaran datang terlambat (setelah expired)** | Order sudah berstatus `EXPIRED`; webhook terlambat tidak boleh mengubahnya jadi `PAID` dan harus dicatat untuk refund/rekonsiliasi (`W3-04`). | `[ ]` `W3-06` (planned) |
| 5 | **Redis restart / key stok hilang (`-2`)** | `reserve.lua` mengembalikan `-2` (`ErrStockNotInitialized`); aplikasi melakukan warm-up `SET stock:{id} (quota - sold) NX` saat startup dan dapat melakukan re-sync/rekonsiliasi dari PostgreSQL (`W1-06`, `W3-05`). | `[x]` `TestReservationServiceEdgeCasesTableDriven/lazy_warmup_on_missing_redis_stock_key_succeeds` (`RIZ-16`, `RIZ-19`) |
| 6 | **Worker / sweeper mati setelah commit DB tapi sebelum release Redis** | Commit DB dilakukan lebih dulu (sehingga tidak pernah ada stok dirilis tanpa status `EXPIRED`); release di Redis menggunakan Lua idempoten dengan marker `released:{resv_id}` (`SET NX` + TTL) sehingga retry/rekonsiliasi tidak menyebabkan double release. | `[x]` `TestSweeperSweepOnceDoesNotReleaseStockOnDBCommitError`, `TestConcurrentCancelAndSweepNoDoubleRelease` (`RIZ-18`, `RIZ-19`, `RIZ-20`) |
| 7 | **User meminta qty > batas per user (`qty > 4`) atau `qty <= 0`** | Ditolak di validasi input & domain service dengan `422 Unprocessable Entity` sebelum menyentuh Redis maupun PostgreSQL. | `[x]` `TestServiceReserveTableDriven`, `TestReservationHandlerHTTP` (`RIZ-17`, `RIZ-19`) |
| 8 | **Stok habis saat 1.000+ request serentak** | `reserve.lua` mengeksekusi cek `s < qty` dan `DECRBY` secara atomik dalam satu eksekusi single-threaded Redis; tepat kuota yang tersedia sukses dan sisanya menerima `409 SOLD_OUT`, stok tidak pernah negatif. | `[x]` `TestConcurrent100UsersVs10Tickets` (unit), `TestIntegrationAtomicReserve1000GoroutinesVs100Stock` (Redis asli) (`RIZ-16`, `RIZ-19`, `RIZ-20`) |
| 9 | **Insert PostgreSQL gagal setelah stok Redis terpotong** | Compensating action langsung memanggil `StockStore.Release` (dengan cap `<= quota`) agar stok tidak bocor. Kegagalan kompensasi dicatat di error log terstruktur untuk rekonsiliasi. | `[x]` `TestServiceReserveCompensatesRedisOnDBError`, `TestReservationServiceEdgeCasesTableDriven` (`RIZ-17`, `RIZ-19`) |
| 10 | **Dua instance sweeper berjalan bersamaan** | Query sweeper memakai `FOR UPDATE SKIP LOCKED` agar tiap baris expired hanya diklaim 1 worker, ditambah guard idempoten `released:{resv_id}` di Lua untuk mencegah double increment stok. | `[x]` `TestIntegrationSweeperTwoParallelInstances200Expired` (`RIZ-18`, `RIZ-20`) |
