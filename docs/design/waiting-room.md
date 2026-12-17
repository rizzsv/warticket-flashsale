# Waiting Room Virtual & Token Giliran (W5-01, `RIZ-34`)

Saat penjualan dibuka, pembeli tidak langsung memukul `POST /v1/reservations`. Mereka masuk antrean event dulu;
worker meloloskan `ADMIT_RATE` pembeli per detik sesuai urutan masuk, dan pembeli yang lolos menerima *admission
token* bertanda tangan yang wajib dikirim di header `X-Queue-Token` saat reservasi. Kode: `internal/waitingroom`.

## 1. Alur

```mermaid
sequenceDiagram
    autonumber
    participant U as Pembeli
    participant API as API
    participant R as Redis
    participant W as Worker (admission job)
    U->>API: POST /v1/events/{id}/queue/join (JWT)
    API->>R: enter.lua — INCR seq, ZADD NX queue:{event}
    API-->>U: 200 WAITING, position, estimated_wait_seconds, retry_after_seconds
    loop tiap QUEUE_ADMIT_INTERVAL (default 1 s)
        W->>R: cek stok semua kategori → flag sold-out
        W->>R: admit.lua — ZPOPMIN ≤ rate×waktu, SET admit:{event}:{user} PX ttl
    end
    U->>API: GET /v1/events/{id}/queue/status (hormati Retry-After)
    API->>R: enter.lua (baca saja)
    API-->>U: 200 ADMITTED + admission_token (exp = akhir admission)
    U->>API: POST /v1/reservations + X-Queue-Token
    API->>API: verifikasi token: tanda tangan, exp, user = pemilik
    API->>R: SET queue:token:used:{jti} NX (klaim sekali pakai)
    API->>API: reservasi: event kategori = event token (EventGate), Lua stok, insert HELD
    API->>R: 201 → admission diakhiri; selain 201 → klaim dikembalikan
    API-->>U: 201 reservasi HELD
```

## 2. Status

| Status | Arti | Isi respons |
|---|---|---|
| `WAITING` | Masih antre | `position` (1-based), `estimated_wait_seconds` = ⌈posisi / rate⌉, `retry_after_seconds` + header `Retry-After` (1 s saat giliran dekat, maks 10 s; diacak dalam [⌈r/2⌉, r], D12) |
| `ADMITTED` | Lolos; boleh reservasi sekali | `admission_token`, `expires_at` |
| `SOLD_OUT` | Semua kategori event habis; admission dihentikan | `position` tetap disimpan |
| `404 NOT_IN_QUEUE` | Belum join, atau admission sudah dipakai/habis | — join lagi (masuk di belakang) |

## 3. Keputusan desain

| # | Keputusan | Alasan |
|---|---|---|
| D1 | Skor antrean = nomor urut `INCR queue:{event}:seq`, bukan `timestamp_ns` (langkah 1 issue) | Skor sorted set adalah float64: timestamp ns (~1,7e18) dibulatkan ~256 ns, dan jam tiap instance API berbeda. Nomor urut memberi FIFO tepat sesuai urutan join sampai di Redis. `ZADD NX` membuat join kedua tetap di posisi awal. |
| D2 | Laju admission dihitung di Lua dari waktu Redis (`TIME`): jatah = (sekarang − jam) × rate / 1000, maks satu detik | Worker lebih dari satu, atau tick yang meleset, tidak menggandakan rate (jebakan issue). Antrean baru tidak dibuka dengan ledakan; setelah jeda dengan antrean berisi (sold out, sale belum mulai, worker mati) paling banyak satu detik jatah dilepas sekaligus. |
| D3 | `QUEUE_ADMIT_RATE` default 50/detik, override per event lewat `PUT /v1/admin/events/{id}/queue/admit-rate` | Issue: "Admin bisa set `ADMIT_RATE` per event (config atau endpoint)". Nilai default adalah setelan operasional yang di-tuning di W5-05, bukan aturan bisnis. |
| D4 | Admission dan token berlaku `QUEUE_ADMISSION_TTL` default 5 menit | Langkah 2–3 issue ("misal 5 menit", "exp 5 menit"). |
| D5 | Token = JWT HS256 dengan kunci turunan `HMAC(JWT_SECRET, "warticket/queue-token/v1")`, `aud=warticket-queue`, `sub`=user, `event_id`, `jti`=id admission, `exp` | "JWT pendek atau HMAC". Kunci berbeda + audience membuat token admission tidak bisa dipakai sebagai access token dan sebaliknya; satu rahasia saja yang perlu dikelola. |
| D6 | Satu admission = satu reservasi sukses: `jti` diklaim (`SET NX`) sebelum handler, dipertahankan bila 201, dikembalikan bila gagal | Langkah 4. Reservasi yang gagal (stok habis, validasi) tidak membakar giliran; dua request paralel dengan token sama hanya satu yang sampai ke handler. |
| D7 | Event token harus sama dengan event kategori yang dipesan, dicek di service reservasi (`reservation.WithAdmissionCheck`) | Event baru diketahui setelah lookup kategori; middleware tidak perlu membaca body dua kali. |
| D8 | `SOLD_OUT` dihitung worker dari stok Redis semua kategori (flag ber-TTL); antrean disimpan, admission berhenti, dan lanjut bila stok kembali (hold kedaluwarsa) | Langkah 5 "berhentiin antrean". Menghapus antrean akan membuang urutan padahal stok bisa kembali. Kategori yang key stoknya belum ada dianggap masih tersedia. |
| D9 | Join diterima untuk event `PUBLISHED` yang sale-nya belum berakhir; admission hanya saat sale window aktif | Pembeli boleh antre sebelum jam buka; tidak ada yang lolos sebelum jam buka. |
| D10 | Join saat sudah di-admit mengembalikan admission yang sama; setelah admission dipakai atau habis, join berikutnya masuk di belakang | Mencegah admission ganda untuk satu user. |
| D11 | Redis mati saat klaim token → `503 QUEUE_UNAVAILABLE` (fail-closed) | Tanpa Redis keunikan token tidak bisa dijamin, dan stok juga di Redis. |
| D12 | `retry_after_seconds` diacak seragam dalam [⌈r/2⌉, r] dari nilai dasar r (1 s dekat giliran … 10 s jauh); maksimum tetap 10 s (W5-05) | Pembeli yang join di detik yang sama mendapat r yang sama dan kembali serempak: load test W5-05 melihat ±4.000 polling status sekaligus tiap 10 s, dan reservasi/checkout di gelombang itu sampai 10× lebih lambat. Dengan pengacakan gelombang hilang (polling status p95 8–20 ms di 4/4 run vs 27–475 ms di 8/8 run tanpa). Rata-rata polling naik ±33 % (jeda rata-rata 7,5 s alih-alih 10 s) — ditukar dengan beban yang merata. Acak dari `crypto/rand`, seperti jitter reconnect `mq`. |

## 4. Kunci Redis

| Kunci | Tipe | Isi |
|---|---|---|
| `queue:{event}` | ZSET | member user id, skor nomor urut join |
| `queue:{event}:seq` | STRING | penghitung urutan join |
| `queue:{event}:clock` | STRING | waktu Redis (ms) admission terakhir, untuk jatah laju |
| `queue:{event}:rate` | STRING | override `ADMIT_RATE` dari admin |
| `queue:{event}:soldout` | STRING, TTL 3× interval | flag sold-out dari worker |
| `queue:{event}:admissions` | STRING | penghitung id admission (`jti` = `{event}.{n}`) |
| `queue:events` | SET | event yang antreannya berisi (dibaca worker) |
| `admit:{event}:{user}` | STRING, TTL admission | id admission aktif |
| `admitted:{event}` | ZSET | user → waktu habis admission (untuk hitungan admission aktif) |
| `queue:token:used:{jti}` | STRING, TTL sampai exp + 1 m | token sudah dipakai |

Skrip `admit.lua` menulis `admit:{event}:{user}` dari prefix di ARGV (bukan KEYS): aman untuk Redis tunggal yang
dipakai project ini, tidak untuk Redis Cluster.

## 5. Durabilitas & kegagalan

- Antrean hanya ada di Redis (Redis dev tanpa AOF). Redis restart = antrean dan admission hilang; pembeli harus
  join lagi. Reservasi, order dan stok di PostgreSQL tidak terpengaruh; stok Redis dipulihkan rekonsiliasi W3-05.
- Token yang sudah terbit tetap sah sampai `exp` walau Redis restart; penanda "sudah dipakai" ikut hilang, sehingga
  dalam jendela itu satu token bisa dipakai lagi. Dampaknya dibatasi aturan W1: satu reservasi `HELD` per user per event.
- Worker mati: tidak ada admission baru; flag sold-out kedaluwarsa sendiri. Join dan status tetap jalan.
- Status dan join tidak menyentuh PostgreSQL kecuali lookup event saat join (cache katalog 3 detik).

## 6. Endpoint

| Method & path | Auth | Respons |
|---|---|---|
| `POST /v1/events/{id}/queue/join` | user | 200 view; 404 event tidak ada; 409 `EVENT_NOT_ON_SALE` |
| `GET /v1/events/{id}/queue/status` | user | 200 view; 404 `NOT_IN_QUEUE` |
| `GET /v1/admin/events/{id}/queue` | admin | `waiting`, `admitted`, `admit_rate`, `rate_overridden`, `sold_out` |
| `PUT /v1/admin/events/{id}/queue/admit-rate` | admin | body `{"admit_rate": 1..100000}`; log WARN dengan `admin_id` |
| `POST /v1/reservations` | user + `X-Queue-Token` | 403 `QUEUE_TOKEN_REQUIRED` / `QUEUE_TOKEN_INVALID` (palsu, milik user lain, event lain) / `QUEUE_TOKEN_EXPIRED` / `QUEUE_TOKEN_USED`; 503 `QUEUE_UNAVAILABLE` |
