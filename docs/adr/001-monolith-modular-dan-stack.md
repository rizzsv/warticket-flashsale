# ADR-001: Arsitektur Monolith Modular dan Pemilihan Stack Awal

- **Status:** Accepted (Fondasi W0; komponen antrean & layanan domain lanjutan bersifat *Planned* untuk W1–W6 dan dapat direvisi lewat ADR berikutnya)
- **Tanggal:** 2026-12-15
- **Konteks Milestone:** `W0 · Setup & fondasi` (`RIZ-10`)

---

## 1. Context

Sistem backend **War Tiket & Flash Sale** harus menangani lonjakan trafik tinggi secara bersamaan pada stok terbatas dengan tiga jaminan utama:

1. **Tidak oversell** saat ribuan request memperebutkan stok yang sama.
2. **Tidak double charge** saat terjadi retry atau duplikasi request/webhook pembayaran.
3. **Tidak ada event yang hilang** jika proses berhenti di tengah jalan.

Pada fase **W0 (Setup & Fondasi)**, proyek belum mengimplementasikan fitur bisnis (katalog, reservasi, checkout, maupun antrean pesan), tetapi perlu menetapkan batas arsitektur kode, stack inti, dan tooling lokal yang cukup ringan untuk dikembangkan cepat sekaligus siap berevolusi tanpa rewrite besar.

---

## 2. Decision

1. **Arsitektur Monolith Modular:**
   Memulai sebagai satu deployable binary API (`cmd/api`) dengan pemisahan domain ketat di bawah `internal/`:
   - `internal/catalog` — katalog event dan kuota tiket (*planned W1*)
   - `internal/reservation` — hold stok atomik & pelepasan kadaluarsa (*planned W1–2*)
   - `internal/order` — checkout idempoten, webhook pembayaran, dan outbox (*planned W3–4*)
   - `internal/platform` — adapter infrastruktur bersama (`config`, `logger`, `httpserver`, `postgres`, `redis`)

2. **Pemilihan Stack & Tooling:**
   - **Bahasa:** Go (`1.26.2`) — concurrency ringan (goroutine), performa tinggi, single binary, dan ekosistem cloud-native yang matang.
   - **HTTP Router:** `github.com/go-chi/chi/v5` (`v5.5.0`) — kompatibel penuh dengan `net/http` stdlib, ringan, composable middleware (`RequestID`, `ClientIPFromRemoteAddr`), tanpa magic reflection.
   - **Konfigurasi 12-Factor:** `github.com/caarlos0/env/v11` (`v11.4.2`) — struct-tag binding yang eksplisit, zero external dependencies, dukungan `required` / `notEmpty` / `envDefault` untuk fail-fast di startup.
   - **Structured Logging:** `log/slog` (Go stdlib) — JSON handler untuk production dan Text handler untuk development, tanpa dependency eksternal tambahan.
   - **Database Utama & Driver:** PostgreSQL (`postgres:16.16-alpine` di dev) dengan `github.com/jackc/pgx/v5` (`v5.9.2`, `pgxpool`) — transaksi ACID kuat untuk order final, native PostgreSQL driver tanpa overhead `database/sql` bila dibutuhkan.
   - **In-Memory Store & Readiness:** Redis (`redis:7.4.12-alpine` di dev) dengan `github.com/redis/go-redis/v9` (`v9.18.0`, `ContextTimeoutEnabled: true`) — disiapkan untuk operasi stok atomik, TTL hold, dan rate limiting di fase berikutnya.
   - **Database Migration Tooling:** `golang-migrate` CLI dengan pasangan file SQL eksplisit (`up` dan `down`) di `migrations/` serta tabel tracking `schema_migrations`.
   - **Testing & Quality Gate:** `testing` stdlib dengan `-race` detector (`CGO_ENABLED=1`), build tag `integration` untuk test infrastruktur nyata, `golangci-lint` (`v1.64.8`), `gofmt` + `goimports` (`v0.54.0`), dan Git hook `.githooks/pre-commit`.
   - **Local Dev Environment:** Docker Compose (`deploy/docker-compose.dev.yml`) dengan versi image di-pin, healthcheck, named volume, dan port override lewat environment variable.
   - **Arah Async Queue (Planned W4):** RabbitMQ direncanakan untuk outbox relay, retry, dan DLQ, dan keputusan detail topologi exchange/queue akan difinalkan di ADR terpisah (ADR-003). `AMQP_URL` baru divalidasi di config W0 tanpa koneksi aktif.

---

## 3. Alternatives Considered

| Area | Alternatif yang Ditolak | Alasan Penolakan |
|---|---|---|
| Arsitektur awal | Langsung microservices terpisah | Overhead network, distributed tracing, deployment, dan transaksi lintas service terlalu mahal sebelum batas domain stabil (pemecahan tetap memungkinkan di W7–8 dari package `internal/*`). |
| HTTP framework | Gin / Echo / Fiber | Membawa abstraction wrapper sendiri di atas `net/http` (atau fasthttp pada Fiber); `chi` tetap idiomatis `net/http` sehingga handler dan middleware mudah diuji dan dipindah. |
| Config library | Viper | Terlalu kompleks untuk kebutuhan W0 (banyak sub-dependency untuk remote config/watching) ketika config 12-factor cukup dari environment variables. |
| PostgreSQL driver | `lib/pq` atau GORM | `lib/pq` dalam mode maintenance; ORM menyembunyikan query SQL dan transaksi eksplisit yang krusial untuk mencegah race condition/oversell. |
| Migration | Auto-migrate ORM | Tidak aman untuk rollback deterministik; file SQL `up`/`down` di `golang-migrate` lebih eksplisit dan mudah diaudit saat code review. |
| Logging | `zap` / `zerolog` | `log/slog` sudah masuk Go standard library dengan performa memadai dan nol dependency tambahan. |
| Async queue (planned) | Apache Kafka dari awal | Operasional ZooKeeper/KRaft dan tuning broker Kafka terlalu berat untuk kebutuhan MVP awal dibandingkan RabbitMQ untuk pattern retry + DLQ (akan dikonfirmasi di ADR-003). |

---

## 4. Consequences

### Positif
- Batas domain di `internal/` terjaga sejak awal tanpa kompleksitas jaringan antar service.
- Semua dependency inti ringan, idiomatis Go (`net/http`, `slog`, `pgx`), dan mudah diuji dengan `-race` maupun integration test.
- Lingkungan dev lokal terisolasi lewat Docker Compose dengan port yang dapat dioverride tanpa memodifikasi file compose.

### Negatif & Trade-offs
- **CGO untuk `-race` di Windows:** `go test -race` membutuhkan `CGO_ENABLED=1` dan compiler C (`gcc` MSYS2 UCRT64 di Windows), sehingga `Makefile` perlu menangani environment `RACE_ENV` per OS.
- **Migrasi manual via CLI:** Developer harus menjalankan `make migrate-up` (atau menaruhnya di workflow deploy) karena tidak ada auto-migrate di kode aplikasi.
- **Monolith single process:** Jika satu komponen mengalami CPU/memory spike sebelum pemisahan service (W7–8), seluruh proses API terpengaruh.

---

## 5. References

- [Organizing a Go module](https://go.dev/doc/modules/layout)
- [The Twelve-Factor App — Config & Logs](https://12factor.net/)
- [Michael Nygard — Documenting Architecture Decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
- [go-chi/chi](https://github.com/go-chi/chi)
- [caarlos0/env](https://github.com/caarlos0/env)
- [jackc/pgx](https://github.com/jackc/pgx)
- [redis/go-redis](https://github.com/redis/go-redis)
- [golang-migrate](https://github.com/golang-migrate/migrate)
