# ADR-002: Stok Atomik di Redis (Lua), Lifecycle Reservasi & Sweeper Auto-Release

- **Status:** Accepted
- **Tanggal:** 2026-12-15
- **Konteks Milestone:** `W1–2 · Katalog & reservasi` (`RIZ-15`)
- **Update 2026-12-16 (`RIZ-25`, W3-05):** rekonsiliasi Redis vs PostgreSQL, lihat §7 *Kalau Redis mati*.

---

## 1. Context & Problem Statement

Pada skenario war tiket / flash sale, ribuan request datang pada detik yang sama untuk memperebutkan satu atau beberapa kategori tiket dengan kuota terbatas (misalnya 1.000 tiket vs 5.000 pengguna simultan).

Sistem harus menjawab tiga tantangan sekaligus:
1. **Throughput & contention:** Memproses lonjakan reservasi tanpa membanjiri lock baris di PostgreSQL.
2. **Invariant tanpa oversell & tanpa stok negatif:** Jumlah tiket yang di-hold dan terjual tidak boleh pernah melampaui `quota`.
3. **Konsistensi lintas sistem (Redis & PostgreSQL):** Redis cepat namun volatil; PostgreSQL tahan lama namun lebih mahal untuk hot-row contention. Tidak ada transaksi atomik 2-phase commit lintas Redis dan PostgreSQL, sehingga urutan operasi, kompensasi kegagalan, dan mekanisme expiry harus eksplisit.

---

## 2. Decision

1. **Dual-Layer Stock Architecture (Option B — Dipilih):**
   - **Redis Atomic Lua Counter** (`stock:{category_id}`) berfungsi sebagai *fast concurrency gatekeeper* saat fase reservasi (`HELD`).
   - **PostgreSQL** tetap menjadi **System of Record (SoR)** untuk status reservasi (`reservations`), penjualan final (`ticket_categories.sold` dengan `CHECK (sold >= 0 AND sold <= quota)`), dan order (`orders`).
2. **Atomicity di Redis memakai Lua Script (`EVALSHA` via `redis.NewScript`):**
   - `reserve.lua`: membaca `KEYS[1]`, mengembalikan `-2` jika belum diinisialisasi, `-1` jika stok `< qty`, atau `DECRBY` dan mengembalikan sisa stok.
   - `release.lua`: menaikkan stok secara atomik dengan batas maksimum `quota` (`min(current + qty, quota)`) dan opsional guard idempotensi `released:{resv_id}` (`SET NX EX`) sehingga release yang terulang tidak pernah menambah stok dua kali.
3. **Per-User Concurrency Protection:**
   - Redis short-TTL lock `SET lock:resv:{user}:{event} <random_token> NX PX 5000` dengan pelepasan **compare-and-delete Lua** (hanya menghapus jika token cocok).
   - Jaring pengaman di database melalui partial unique index `uq_reservations_user_event_held ON reservations (user_id, event_id) WHERE status = 'HELD'`.
4. **Compensating Action saat Kegagalan DB:**
   - Urutan reservasi: validasi → acquire user lock → cek reservasi aktif → `Redis.Reserve` → `Postgres.Insert(HELD)`.
   - Jika `Postgres.Insert` gagal, service **wajib** menjalankan kompensasi `Redis.Release` sebelum melepaskan lock.
5. **Auto-Release Reservasi Expired memakai Sweeper Polling (`FOR UPDATE SKIP LOCKED`):**
   - Background sweeper pada `cmd/worker` (dan dapat diuji deterministik) menjalankan batch query `WHERE status = 'HELD' AND expires_at < now() ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED`, mengubah status menjadi `EXPIRED` lalu **commit dulu**, baru mengeksekusi idempotent `Redis.Release` per reservasi.

---

## 3. State Machine & Consistency Model

Detail diagram state dan sequence tersedia di [docs/design/reservation-flow.md](../design/reservation-flow.md).

### Model Konsistensi Lintas Redis & PostgreSQL
- **System of Record:** PostgreSQL (`reservations`, `ticket_categories`, `orders`).
- **Jendela Ketidaksinkronan (Failure Windows):**
  1. *Crash setelah `Redis.Reserve`, sebelum `Postgres.Insert`:* Stok Redis berkurang sementara tanpa baris DB (under-allocation sementara, **bukan oversell**). Dideteksi oleh job rekonsiliasi (`W3-05`) yang menghitung ulang `quota − sold − HELD − PENDING_PAYMENT` (§7).
  2. *Crash setelah Sweeper `COMMIT (EXPIRED)`, sebelum `Redis.Release`:* Baris DB sudah `EXPIRED`, stok Redis belum kembali (under-allocation sementara, **bukan oversell**). Dipulihkan oleh rekonsiliasi (`W3-05`), dan jika release dicoba ulang untuk `resv_id` sama, marker `released:{resv_id}` mencegah double release.
- **Invariant yang selalu dijaga:** Pada semua skenario kegagalan tunggal di atas, sistem memilih **fail-closed (under-sell sementara yang bisa direkonsiliasi)**, bukan **oversell**.

---

## 4. Alternatives Considered

### A. Mekanisme Pengurangan Stok

| Opsi | Deskripsi | Alasan Ditolak / Dipilih |
|---|---|---|
| **(a) `SELECT ... FOR UPDATE` hanya di PostgreSQL** | Setiap request reservasi mengunci baris `ticket_categories` di PostgreSQL. | Ditolak untuk gate reservasi utama: di bawah ribuan request paralel ke 1 kategori tiket populer, antrean row-lock & connection pool PostgreSQL cepat jenuh. Tetap dipakai pada tahap checkout final (`W3-02`). |
| **(b) Redis Atomic Lua Counter + PostgreSQL SoR *(Dipilih)*** | Redis menahan lonjakan reservasi via Lua single-threaded; PostgreSQL menyimpan record reservasi & penjualan final dengan `CHECK (sold <= quota)`. | **Dipilih:** throughput sangat tinggi untuk flash sale, zero oversell di layer Redis, tetap memiliki jaminan ACID dan auditabilitas di PostgreSQL. |
| **(c) Distributed Lock per Kategori Tiket** | Mengunci seluruh kategori (`lock:cat:{id}`) di Redis lalu melakukan `GET`/`SET` stok dari aplikasi Go. | Ditolak: serialisasi lock tingkat aplikasi menambah round-trip jaringan (acquire → get → set → release), rawan lock timeout saat GC/network jitter, dan lebih lambat daripada 1 eksekusi atomik Lua. |

### B. Redis Lua vs `WATCH` / `MULTI` / `EXEC`
- `WATCH`/`MULTI`/`EXEC` bersifat optimistic locking: ketika 1.000 goroutine mengakses key `stock:{id}` bersamaan, sebagian besar transaksi gagal dan harus melakukan retry berulang (thundering herd / livelock).
- **Lua Script (`EVALSHA`)** dieksekusi atomik dalam satu langkah di server Redis tanpa retry loop akibat contention key, dengan 1 round-trip jaringan.

### C. Sweeper `FOR UPDATE SKIP LOCKED` vs Redis Keyspace Notifications
- **Redis Keyspace Notifications (`__keyevent@0__:expired`)** bersifat *fire-and-forget* (pub/sub): jika worker sedang restart atau terputus sesaat saat key kadaluarsa, event expired hilang permanen sehingga reservasi tertahan selamanya. Selain itu, waktu expiry lazy di Redis tidak deterministik.
- **Sweeper Polling PostgreSQL (`FOR UPDATE SKIP LOCKED`)** bersifat durable (sumber kebenaran tetap di tabel `reservations`), aman dijalankan multi-instance tanpa memblokir satu sama lain, dan dapat diuji secara deterministik.

---

## 5. Consequences & Trade-offs

### Positif
- Eliminasi race condition `GET`-lalu-`DECR` di kode Go; 1.000+ request paralel terhadap 1 kategori diproses cepat dan deterministik.
- `FOR UPDATE SKIP LOCKED` + Lua `released:{resv_id}` membuat sweeper aman dijalankan paralel tanpa double release.
- Kegagalan Redis atau PostgreSQL memiliki jalur degradasi yang jelas (fail-closed, tidak pernah oversell).

### Negatif & Trade-offs
- **Warm-up wajib:** Key `stock:{category_id}` di Redis harus diinisialisasi (`SET ... NX`) dari PostgreSQL sebelum menerima reservasi. Sejak `W3-05` semua jalur warm-up (startup API, job worker, lazy warm-up di reservasi) memakai rumus yang sama: `quota − sold − Σ HELD − Σ PENDING_PAYMENT` (§7).
- **Butuh rekonsiliasi berkala:** Crash proses tepat di celah antara mutasi Redis dan PostgreSQL dapat menyebabkan sedikit stok "tertahan" sementara sampai job rekonsiliasi (`W3-05`) menyelaraskan counter Redis dari PostgreSQL.
- **Kompleksitas dua store:** Testing wajib mencakup unit test mock sekaligus integration test ke Redis & PostgreSQL nyata via Testcontainers (`RIZ-20`).

---

## 6. Failure Handling Ringkas

- **Redis unreachable / timeout:** `POST /v1/reservations` gagal cepat (`503`/`500`) tanpa menulis ke PostgreSQL; tidak ada mutasi parsial.
- **PostgreSQL insert gagal setelah `Redis.Reserve`:** Langsung jalankan kompensasi `Redis.Release` dengan context non-canceled terbatas timeout; jika kompensasi juga gagal, log level `ERROR` dengan `category_id` dan `qty` (tanpa PII/secret) agar ditangani rekonsiliasi.
- **Lock expired sebelum handler selesai:** Pelepasan lock memakai compare-and-delete Lua (`if GET(key) == token then DEL(key)`), sehingga tidak pernah menghapus lock milik request lain.

---

## 7. Kalau Redis mati (rekonsiliasi, `W3-05`)

PostgreSQL adalah sumber kebenaran. Nilai yang **harus** ada di `stock:{category_id}` dihitung dalam satu statement
(satu snapshot), `internal/reconcile`:

```text
expected = max(quota − sold − Σqty(reservasi HELD) − Σqty(order PENDING_PAYMENT), 0)
```

Semua reservasi `HELD` dihitung, termasuk yang sudah lewat `expires_at` tapi belum di-sweep: unitnya masih ditahan
di Redis sampai sweeper melepasnya (konflik C7). `CONVERTED` tidak dihitung dua kali: order `PENDING_PAYMENT`-nya yang
dihitung, dan order `PAID` sudah masuk `sold`.

**Arah ketidaksinkronan normal.** Reservasi mengurangi Redis **sebelum** baris `HELD` ter-commit; setiap pelepasan
(cancel, sweeper, order kedaluwarsa, webhook `FAILED`) commit di PostgreSQL **sebelum** menambah Redis. Jadi pekerjaan
yang sedang berjalan hanya bisa membuat Redis tampak **di bawah** `expected`, tidak pernah di atasnya.

| Kejadian | Penanganan |
|---|---|
| Redis restart tanpa data / key dihapus | Key dibuat ulang `SET NX expected`. Selama key hilang, `reserve` dan `release` adalah no-op (`-2`), jadi tidak ada yang tercatat ganda di antara baca dan tulis; pengecualian yang tersisa ada di *Risiko sisa* di bawah. Dijalankan saat startup API, saat startup worker, tiap `RECONCILE_INTERVAL` (default 1 menit), dan oleh lazy warm-up reservasi. Dicatat `WARMED_UP`. |
| Redis **di atas** `expected` (bahaya: bisa menjual unit yang tidak ada) | Mode default (job worker) hanya melapor: log `WARN` + baris `stock_discrepancies` `REPORTED`. Mode `fix=true` (endpoint admin) **langsung menurunkan**: pekerjaan berjalan hanya bisa menyembunyikan sebagian kelebihan, tidak memalsukannya, jadi penurunan tidak pernah membuang unit yang benar-benar tersedia. |
| Redis **di bawah** `expected` (under-sell) | Dilaporkan. Mode `fix=true` hanya menaikkan bila kategori **sepi**: tidak ada lock reservasi `lock:resv:*:{event}` (dipegang dari sebelum decrement Redis sampai baris `HELD` ter-commit) dan tidak ada perubahan reservasi/order kategori dalam 30 detik terakhir (menutup jeda commit → release Redis). Bila tidak sepi → `DEFERRED`, tidak ada perubahan; admin mengulang saat event sepi. |

Detail lain:

- **Konfirmasi dua sampel.** Selisih baru ditindaklanjuti bila dua sampel berturut-turut (Redis lalu PostgreSQL)
  menunjukkan selisih yang sama; selisih yang berubah dianggap pekerjaan berjalan (`TRANSIENT`) dan dicek lagi
  putaran berikutnya.
- **Koreksi relatif.** Perbaikan memakai `adjust.lua` (`current + delta`, dibatasi `[0, quota]`), bukan `SET`, sehingga
  decrement reservasi yang terjadi setelah sampel tidak tertimpa.
- **Serialisasi.** Satu rekonsiliasi per kategori sekaligus (`pg_try_advisory_xact_lock`) di semua instance API dan
  worker; admin yang bertabrakan mendapat `409 RECONCILE_IN_PROGRESS`. Koreksi yang sama tidak pernah diterapkan dua kali.
- **Persistence Redis.** RDB/AOF memperkecil kehilangan data, tetapi tidak menjadi dasar kebenaran: setelah restart,
  nilai lama dari snapshot bisa sudah basi. Rekonsiliasi membandingkannya dengan PostgreSQL dan melaporkannya.

**Risiko sisa (konflik C9).** Dua celah milidetik di sekitar warm-up setelah Redis kehilangan data membuat counter yang
dibangun ulang bisa kelebihan:

1. Reservasi yang sudah mengurangi Redis tepat sebelum data hilang, tetapi baris `HELD`-nya baru ter-commit setelah
   warm-up menghitung `expected`. Tidak ada rumus atas PostgreSQL yang bisa melihat baris yang belum ter-commit.
2. Pelepasan yang sudah commit di PostgreSQL sebelum warm-up menghitung `expected`, tetapi langkah Redis-nya baru jalan
   setelah key dibuat ulang (marker `released:{id}` ikut hilang), sehingga unit itu terhitung dua kali.

Besarnya dibatasi oleh pekerjaan yang sedang berjalan pada saat itu. Penjagaan terakhir tetap di PostgreSQL: webhook `PAID`
menaikkan `sold` dengan `sold + qty <= quota` dan `CHECK (sold <= quota)`; pembayaran yang tidak muat dicatat
`REFUND_REQUIRED`, tidak pernah oversell. Rekonsiliasi berikutnya melaporkan kelebihan Redis, dan `fix=true` langsung
menurunkannya (arah yang selalu aman).

Bukti: `TestIntegrationReconcileRestoresDeletedKeyWithinInterval`, `TestIntegrationReconcileReportsDriftAndAdminFixesIt`,
`TestIntegrationReconcileFixAlongsideReservationsDoesNotOverAllocate` (mutation test: tanpa cek "sepi", 45 unit ditahan
untuk kuota 40), `TestIntegrationReconcileRedisFlushDuringTrafficNeverOversells`.

---

## 8. References

- [Redis Documentation — Persistence (RDB & AOF)](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

- [Redis Documentation — Scripting with Lua](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/)
- [Redis Documentation — Keyspace Notifications](https://redis.io/docs/latest/develop/use/keyspace-notifications/)
- [PostgreSQL Documentation — The Locking Clause (`FOR UPDATE SKIP LOCKED`)](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
- Martin Kleppmann, *Designing Data-Intensive Applications*, Ch. 7 (Transactions) & Ch. 8 (The Trouble with Distributed Systems)
