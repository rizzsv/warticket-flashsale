# ADR-004: Rate Limiting Token Bucket di Redis, Fail-Open

- **Status:** Accepted
- **Tanggal:** 2026-12-17
- **Konteks Milestone:** `W5 · Waiting room, rate limit & load test` (`RIZ-35`)
- **Terkait:** ADR-002 (stok atomik di Redis), [`docs/design/waiting-room.md`](../design/waiting-room.md) (W5-01)

---

## 1. Konteks

Bot dan skrip bisa mengirim request jauh lebih cepat daripada manusia. Waiting room (W5-01) sudah membatasi
*siapa* yang boleh reservasi; rate limit membatasi *seberapa sering* satu pemanggil boleh memukul endpoint.
Aturan dari `RIZ-35`:

| Aturan | Batas | Kunci |
|---|---|---|
| `reservation` (`POST /v1/reservations`) | 5 / menit | user |
| `queue_join` (`POST /v1/events/{id}/queue/join`) | 10 / menit | IP |
| `catalog` (`GET /v1/events`, `GET /v1/events/{id}`) | 60 / menit | IP |

API bisa berjalan lebih dari satu instance, jadi hitungan harus ada di satu tempat bersama (Redis) dan jam yang
dipakai harus sama untuk semua instance.

## 2. Keputusan

1. **Token bucket** per aturan per pemanggil, di hash Redis `rl:{rule}:{key}` (`tokens`, `last_refill`).
   Kapasitas = batas, isi ulang = batas per window. Satu skrip Lua (`internal/ratelimit/token_bucket.lua`)
   mengisi ulang, mengambil token dan menyimpan state secara atomik, memakai `redis.call('TIME')`, lalu
   `PEXPIRE` sampai bucket penuh lagi (+1 s). Key yang hilang = bucket penuh.
2. **Kunci:** user id bila login (`auth.UserFromContext`), selain itu IP klien. Aturan `queue_join` dan `catalog`
   selalu per IP (`Rule.ByIP`), sesuai issue.
3. **IP klien** diambil dari router: TCP peer, kecuali peer termasuk `TRUSTED_PROXIES` (CIDR). Hanya dalam kasus
   itu `X-Forwarded-For` dibaca dari kanan ke kiri, melewati hop tepercaya (`middleware.ClientIPFromXFF` chi).
   Default kosong: header proxy diabaikan, klien yang terhubung langsung tidak bisa memalsukan IP. IP yang tidak
   bisa ditentukan berbagi satu bucket `ip:unknown`.
4. **Respons:** 429 `RATE_LIMITED` dengan envelope error standar, `Retry-After` (detik, dibulatkan ke atas, min 1)
   dan `RateLimit-Limit` / `RateLimit-Remaining` / `RateLimit-Reset` (bentuk tiga field dari draft IETF "RateLimit
   header fields for HTTP"). Header `RateLimit-*` juga dikirim pada request yang lolos.
5. **Fail-open:** bila Redis gagal, request diteruskan tanpa header rate limit dan kegagalan dicatat ERROR (aturan
   dan request id, tanpa IP/user).
6. **Konfigurasi di satu tempat:** `app.RateLimitRules(cfg)`; nilai dari env `RATE_LIMIT_RESERVATION`,
   `RATE_LIMIT_QUEUE_JOIN`, `RATE_LIMIT_CATALOG` (format `<request>/<window>`, default = nilai issue).

## 3. Token bucket vs sliding window

| Kriteria | Fixed window counter | Sliding window log | Sliding window counter | **Token bucket** |
|---|---|---|---|---|
| Ledakan di batas window | Bisa 2× batas (akhir window + awal window berikut) | Tidak | Kira-kira, tidak tepat | Paling banyak kapasitas, lalu laju tetap |
| State per pemanggil | 1 counter | 1 entri per request (ZSET) | 2 counter | 2 field |
| Biaya per request | `INCR` | `ZADD` + `ZREMRANGEBYSCORE` + `ZCARD`, tumbuh dengan batas | 2 `GET` + `INCR` | 1 skrip O(1) |
| `Retry-After` tepat | Sampai akhir window | Dari entri tertua | Perkiraan | Waktu sampai 1 token: `(1 − tokens) × window / batas` |

Token bucket dipilih (juga diminta issue): state kecil dan tetap, O(1), membiarkan ledakan kecil yang wajar
(pengguna asli menekan tombol beberapa kali) lalu menahan ke laju rata-rata, dan memberi `Retry-After` yang
tepat. Konsekuensinya, "5 per menit" berarti **maksimal 5 beruntun, lalu 1 tiap 12 detik**, bukan "tepat 5 per
jendela menit kalender": request ke-6 yang datang cepat ditolak (AC), tetapi pemanggil yang menyebar request bisa
melewati 5 dalam satu menit penuh sedikit. Sliding window log memberi batas tepat per 60 detik bergulir, dengan
biaya memori yang tumbuh sebanding batas; itu tidak diperlukan di sini.

## 4. Fail-open vs fail-closed

| | Fail-open (dipilih) | Fail-closed |
|---|---|---|
| Redis mati | Request lolos tanpa batas | Semua request yang dibatasi ditolak (429/503) |
| Risiko | Bot tidak dibatasi selama Redis mati | Seluruh katalog & join mati karena komponen proteksi |
| Mitigasi | Reservasi tetap dijaga waiting room (token wajib; klaim token *fail-closed*, W5-01) dan stok Redis (reservasi gagal bila Redis mati) | — |

Rate limit adalah lapisan proteksi, bukan sumber kebenaran: saat Redis mati, operasi penting (reservasi) sudah
gagal atau terjaga oleh mekanisme lain, sedangkan katalog masih bisa dilayani dari PostgreSQL. Menolak semua
request karena limiter tidak bisa menghitung justru menambah outage. Karena itu limiter memilih fail-open dan
mencatat ERROR agar terlihat di log/monitoring.

Konsekuensi yang diterima: selama Redis tidak bisa dijangkau, setiap request yang dibatasi menunggu sampai
klien Redis menyerah (timeout dial bawaan go-redis 5 s), sama seperti operasi Redis lain di request itu.

## 5. Yang tidak dilakukan

- **Limiter di memori proses** (`golang.org/x/time/rate`): tidak konsisten antar instance (jebakan issue). Tidak
  ditambahkan sebagai lapisan lokal karena belum ada kebutuhan terukur.
- **WAF / proteksi DDoS jaringan:** di luar scope (`RIZ-35` Out).
- **Load test dari satu mesin:** semua VU k6 datang dari satu IP, sehingga aturan per IP akan menahan seluruh
  load test. Cara menjalankan load test terhadap aturan ini diputuskan dan dicatat di W5-04 (`RIZ-37`).
