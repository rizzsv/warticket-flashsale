# War Tiket & Flash Sale (Go)

[![Go Version](https://img.shields.io/badge/Go-1.26.2-00ADD8?logo=go)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Coverage](https://img.shields.io/badge/domain%20coverage-reservation%2075.6%25%20%7C%20auth%2075.5%25%20%7C%20catalog%2070.5%25-brightgreen)
![CI](https://img.shields.io/badge/CI-planned%20in%20W6-lightgrey)

Backend layanan **war tiket & flash sale** berbasis Go untuk menahan lonjakan ribuan pengguna yang memperebutkan stok terbatas secara bersamaan. Sistem dirancang untuk mencegah **overselling** (stok terjual melebihi kuota), mencegah **double charge** saat terjadi retry atau duplikasi pembayaran, dan memastikan **tidak ada event transaksi yang hilang** saat proses gagal. **Load test di satu laptop: 5.000 pembeli rebutan 1.000 tiket, terjual tepat 1.000 di setiap run (13 run, 0 oversell), p95 reservasi 164 ms / p99 336 ms, error rate 0 %, ±690 request/detik** — lihat § Hasil Load Test.

> **Status saat ini — Phase W4 (Queue, Outbox, Retry & DLQ) Selesai:** Selain fondasi W0, repository kini mencakup skema PostgreSQL penuh (`migrations/000002_init_schema.*`), repository layer (`pgx/v5` + `sqlc` + `WithTx`), API katalog dengan cursor pagination & cache-aside Redis, autentikasi JWT (`HS256` + bcrypt cost 12 + RBAC admin), stok atomik Redis Lua (`reserve.lua`, `release.lua`, `release_once.lua`), API reservasi dengan hold TTL 10 menit + lock per user + kompensasi, background sweeper (`cmd/worker`, `FOR UPDATE SKIP LOCKED`), unit test domain ≥ 70% (`-race`), serta integration test otomatis memakai Testcontainers (`postgres:16.16-alpine` & `redis:7.4.12-alpine`). **W3 (selesai):** middleware `Idempotency-Key` (`RIZ-21`) `POST /v1/checkout` transaksional (`RIZ-22`: reservasi `HELD` → order `PENDING_PAYMENT` dalam satu transaksi, payment intent diminta setelah commit, order kedaluwarsa dikembalikan stoknya oleh worker), payment gateway simulator `cmd/paysim` (`RIZ-23`: webhook bertanda tangan HMAC-SHA256, mode chaos, intent idempoten per `Idempotency-Key`), dan webhook pembayaran `POST /v1/webhooks/payment` (`RIZ-24`: verifikasi HMAC atas raw body, dedup `event_id`, `PAID` menaikkan `sold` tepat sekali, `FAILED` mengembalikan stok, pembayaran terlambat → `PAID_AFTER_EXPIRY`), dan rekonsiliasi stok Redis vs PostgreSQL (`RIZ-25`: job worker tiap 1 menit + saat startup, mode lapor ke `stock_discrepancies`, perbaikan lewat `POST /v1/admin/categories/{id}/reconcile?fix=true`), dan suite e2e checkout `make test-e2e` (`RIZ-26`: double submit, retry key sama, key beda, webhook dobel/gagal/telat/palsu, reservasi kedaluwarsa, flash sale dengan gateway chaos; invariant stok dicek di akhir setiap test). **W4 (selesai):** RabbitMQ dengan topologi `orders` → antrean `order.paid.*` + DLQ per antrean, klien `internal/platform/mq` (publisher confirms, manual ack, prefetch 20, reconnect otomatis) di API dan worker (`RIZ-27`, [ADR-003](docs/adr/003-rabbitmq-vs-kafka.md), [`docs/messaging.md`](docs/messaging.md)), transactional outbox (`RIZ-28`: `order.created`/`paid`/`failed`/`expired` ditulis ke `outbox_events` di transaksi yang sama dengan perubahan order, skema di [`docs/events.md`](docs/events.md)), relay outbox di worker (`RIZ-29`: `FOR UPDATE SKIP LOCKED`, publisher confirms, < 1 s setelah commit, aman dijalankan paralel, at-least-once), consumer `order.paid` (`RIZ-30`: e-tiket berkode acak + QR, email lewat Mailpit, konfirmasi order, `GET /v1/orders/{id}/tickets`, idempoten terhadap pesan dobel), dan rekap penjualan (`RIZ-31`: read model `sales_summary`, `GET /v1/admin/events/{id}/summary`, `make verify-summary`), dan retry & DLQ (`RIZ-32`: retry 5 s/30 s/2 m lewat antrean delay ber-TTL + jitter, error permanen langsung ke DLQ, peek & replay DLQ untuk admin, tanpa pesan hilang), dan suite ketahanan (`RIZ-33`, `make test-resilience`: worker dihentikan di tengah, RabbitMQ restart, pesan dobel, pesan rusak — lihat § Ketahanan). **W5 (berjalan):** waiting room (`RIZ-34`: antrean per event di Redis, admission `QUEUE_ADMIT_RATE`/detik sesuai urutan join oleh worker, `X-Queue-Token` bertanda tangan wajib di `POST /v1/reservations` — lihat § Waiting Room) dan rate limit token bucket di Redis (`RIZ-35`: per user untuk reservasi, per IP untuk join antrean & katalog, 429 + `Retry-After`, fail-open, [ADR-004](docs/adr/004-rate-limiting.md) — lihat § Rate Limit) dan dashboard admin (`RIZ-36`: `/admin` + `GET /v1/admin/events/{id}/stats`, cache 1 detik — lihat § Dashboard Admin) dan skrip load test k6 (`RIZ-37`: `make loadtest-seed`/`loadtest-run`/`loadtest-verify` di stack terisolasi, 5.000 pembeli vs 1.000 tiket, verifikasi data akhir — lihat [`loadtest/README.md`](loadtest/README.md)) dan tuning berbasis profil (`RIZ-38`: pprof di port loopback terpisah, singleflight cache event, `retry_after` diacak — lihat § Hasil Load Test). CI/CD (W6) belum diimplementasikan.

---

## Hasil Load Test

5.000 pembeli (k6, semua mulai di detik yang sama) memperebutkan 1.000 tiket (VIP 200 + Festival 800) lewat alur
lengkap: join waiting room → polling sampai di-admit → reservasi → checkout → bayar (payment simulator auto-pay).
**Di setiap run tercatat terjual tepat 1.000, tanpa oversell dan tanpa tiket dobel** (`make loadtest-verify`, 9 cek
di PostgreSQL dan Redis). Cara menjalankan, skenario, dan semua hasil mentah: [`loadtest/README.md`](loadtest/README.md),
[`loadtest/results/`](loadtest/results/).

**Mesin:** satu laptop untuk k6 *dan* seluruh sistem — AMD Ryzen 7 7735HS, WSL2 dibatasi 6 CPU / 4 GB RAM / swap
2 GB, Docker di VM yang sama, Go 1.26.8, k6 v2.4.0. k6 sendiri memakai ±1,5 GB untuk 5.000 VU, sehingga VM swap di
setiap run (150–720 MB). Angka di bawah mengukur laptop ini, bukan kapasitas server; tidak ada klaim production-ready.

### Sebelum → sesudah tuning (median 3 run masing-masing; rentang dalam kurung)

| Metrik (k6, kecuali disebut lain) | Sebelum (`baseline`, `-2`, `-3`) | Sesudah (`fix3-db-pool-30`, `final-confirm`, `-2`) |
|---|---|---|
| Terjual / verify | **1.000 / lulus 9/9** (3 dari 3) | **1.000 / lulus 9/9** (3 dari 3) |
| Error rate (`http_req_failed`, respons tak terduga) | 0 % | 0 % |
| Reservasi p95 | 164 ms (147–3.184) | 164 ms (140–224) |
| Reservasi p99 | 200 ms (164–3.278) | 336 ms (286–510) |
| Join antrean p95 | 2.280 ms (1.490–4.363) | **1.041 ms** (974–1.287) |
| Join antrean p95, sisi server (access log) | 2.173 ms (680–3.499) | **691 ms** (549–908) |
| Polling status p95 | 152 ms (27–475) | **14 ms** (12–20) |
| Checkout p95 / p99 | 188 / 255 ms | 153 / 200 ms |
| Query `GetEventByID` per run (`pg_stat_statements`) | 4.374 | **1.165** (−73 %) |
| Throughput | 569 req/s (38.989 request) | 694 req/s (49.641 request)* |

\* Throughput naik karena polling lebih sering (rata-rata jeda 7,5 s, bukan 10 s; perbaikan 2), bukan karena
kapasitas bertambah. Threshold issue `reservasi p95 < 300 ms` tercapai di 3/3 run sesudah, tetapi juga di 2/3 run
sebelum: di laptop ini ekor latensi reservasi (p99) didominasi swap dan bervariasi besar antar-run, jadi tidak
diklaim sebagai hasil tuning.

### Yang ditemukan dan diperbaiki (data dulu, satu perubahan per run)

1. **Stampede cache event saat jam buka.** Profil CPU menunjukkan API hampir menganggur (±28 % satu core), tetapi
   join p95 sisi server 2,2 s. `pg_stat_statements`: 4.374 query `GetEventByID` untuk 5.000 join — cache event 3 s
   kosong saat semua join datang bersamaan, sehingga hampir semua ke PostgreSQL dan antre di pool 10 koneksi.
   **Perbaikan:** `singleflight` di `catalog.Service.GetEventDetail` — miss yang bersamaan untuk satu event berbagi
   satu load. Hasil: 4.374 → 1.142–1.262 query per run (di 9 dari 9 run sesudahnya), join p95 sisi server median
   2.173 → 691 ms.
2. **Gelombang polling setiap 10 detik.** Timeline per 2 detik dari access log: ±3.500–4.500 polling status datang
   sekaligus di t = 10, 20, 30 s (normalnya ±500), karena semua pembeli yang join di detik yang sama diberi
   `retry_after` 10 s yang sama; reservasi/checkout yang jatuh di gelombang itu sampai 10× lebih lambat.
   **Perbaikan:** `retry_after` diacak seragam dalam [⌈r/2⌉, r] (tetap maks 10 s,
   [design D12](docs/design/waiting-room.md)). Hasil: gelombang hilang (maks ±2.000 per 2 detik, merata), polling
   status p95 8–20 ms di 4/4 run dengan perbaikan ini vs 27–475 ms di 8/8 run tanpanya; run ablation
   (`ablation-no-jitter`, konfigurasi akhir tanpa perbaikan ini) memunculkan gelombangnya lagi.
3. **Dicoba, dampak tidak terbukti:** pool Redis 200 koneksi (2.320 goroutine menunggu koneksi Redis di detik
   pertama; sesudahnya 252 di satu run dan 2.932 di run lain → **tidak dipakai**), dan `DB_MAX_CONNS=30` untuk stack
   load test (goroutine menunggu koneksi PostgreSQL 34 → 0 di dua run, tapi 35 dan 69 di dua run lain → dipertahankan
   di `loadtest/loadtest.env`, tidak diklaim sebagai perbaikan; default aplikasi tetap 10).

Alat ukur: `net/http/pprof` di listener terpisah yang hanya boleh loopback (`PPROF_ADDR`, default mati), CPU/heap
profile dan dump goroutine selama run, `pg_stat_statements`, durasi per request di access log, `vmstat`
(`sh loadtest/measure.sh <nama>`).

### Bukti `sold = 1000` (`make loadtest-verify`, run `final-confirm-2`)

```text
  Festival   quota   800  sold   800  paid   800  held    0  pending    0  redis 0
  VIP        quota   200  sold   200  paid   200  held    0  pending    0  redis 0
  orders: map[PAID:1000]
PASS  tiket PAID = expected                  SUM(qty) order PAID = 1000, expected 1000
PASS  sold = expected                        SUM(sold) = 1000, expected 1000
PASS  tidak ada oversell                     -
PASS  stok Redis = PostgreSQL                -
PASS  stok Redis = 0                         total 0, 0 key hilang
PASS  tidak ada tiket dobel                  1000 tiket, 1000 kode unik, 0 order PAID dengan jumlah tiket salah, 0 tiket untuk order belum PAID
PASS  outbox pending = 0                     0 event belum dipublikasikan
PASS  tidak ada reservasi/order menggantung  HELD 0 tiket, PENDING_PAYMENT 0 tiket
PASS  tidak ada pembayaran terlambat         0 order PAID_AFTER_EXPIRY (dibayar tanpa tiket)
all 9 checks passed
```

### Ringkasan k6 (run `final-confirm-2`)

```text
run final-confirm-2: 5000 buyers, event cc18677e-4fe2-468e-b426-6781b31fe80e, 1000 tickets
reservation_success 1000  checkout_success 1000  sold_out 4000
http_reqs 49641 (688.8/s)  http_req_failed 0.000%  unexpected_outcome 0.000%
join      p95 973.6 ms  p99 1045.0 ms  max 1648.1 ms
status    p95 13.9 ms  p99 36.9 ms  max 226.9 ms
reserve   p95 139.6 ms  p99 510.2 ms  max 613.8 ms
checkout  p95 142.5 ms  p99 179.8 ms  max 212.2 ms
time_in_queue p50 13084.5 ms  p95 21396.9 ms
```

**Pelajaran.** Benar dulu, baru cepat: eksperimen tanpa Lua (RIZ-37) menjual 1.604 tiket untuk kuota 1.000, dan
`verify` menangkapnya. Bottleneck di sini bukan CPU melainkan *antrean*: ribuan request yang datang di detik yang
sama mengantre di pool PostgreSQL lalu di pool Redis, dan polling yang serempak menciptakan lonjakan buatan sendiri —
dua-duanya baru terlihat dengan menghitung (query, goroutine, request per 2 detik), bukan menebak. Satu laptop
memberi variasi besar antar-run, jadi setiap angka di atas adalah median beberapa run, dan yang tidak konsisten
ditulis apa adanya.

**Dashboard saat war** (RIZ-36): `GET /v1/admin/events/{id}/stats` dipolling tiap detik selama `final-confirm` —
stok Redis 964 → 805 → 655 → … → 0, terjual 0 → 1.000, `sold_out` menjadi `true` di detik ke-22
([`final-confirm.dashboard.txt`](loadtest/results/final-confirm.dashboard.txt)). Latensinya di bawah beban: p50 8 ms,
p95 65 ms (sisi server) dan 20 ms di `final-confirm-2` — target RIZ-36 p95 < 50 ms terpenuhi di integration test
(4,5 ms) tetapi tidak di satu dari dua run load test ini.

## Tujuan & Batasan Phase W0

**Sudah tersedia di W0:**
- Struktur Go modular monolith (`cmd/`, `internal/`, `migrations/`, `deploy/`, `docs/adr/`).
- Konfigurasi 12-factor dari environment variable dengan validasi fail-fast (`caarlos0/env/v11`).
- HTTP server (`go-chi/chi/v5`) dengan middleware `RequestID` (`X-Request-ID`), `ClientIPFromRemoteAddr`, access log terstruktur (`log/slog`), panic recovery (`500`), probe `/healthz` & `/readyz`, serta graceful shutdown (`SIGINT`/`SIGTERM`, timeout 15s).
- Infrastruktur dev Docker Compose: PostgreSQL (`16.16-alpine`) + Redis (`7.4.12-alpine`) dengan healthcheck, volume persisten, port override via env, client `pgxpool` & `go-redis`, serta alur migrasi `golang-migrate`.
- Tooling kualitas kode: `Makefile`, `golangci-lint` (`v1.64.8`), `gofmt` + `goimports` (`v0.54.0`), dan `.githooks/pre-commit`.

**Di luar scope W0 (belum dibangun):**
- Skema tabel bisnis, katalog event, JWT auth, stok atomik Redis Lua, checkout idempoten, payment simulator, RabbitMQ/outbox relay, rate limit, waiting room, load test k6, dan GitHub Actions CI.

---

## Technology Stack & Versi (Aktual W0)

| Area | Pilihan & Versi | Status |
|---|---|---|
| Bahasa | Go `1.26.2` | Implemented |
| HTTP Router | `github.com/go-chi/chi/v5` `v5.5.0` | Implemented |
| Config | `github.com/caarlos0/env/v11` `v11.4.2` | Implemented |
| Logging | Go stdlib `log/slog` (JSON / Text) | Implemented |
| PostgreSQL | `postgres:16.16-alpine` + `github.com/jackc/pgx/v5` `v5.9.2` (`pgxpool`) | Implemented |
| Redis | `redis:7.4.12-alpine` + `github.com/redis/go-redis/v9` `v9.18.0` | Implemented |
| Migration | `golang-migrate` CLI (`migrate` versi `dev`) | Implemented |
| Linter & Formatter | `golangci-lint` `v1.64.8`, `gofmt`, `goimports` `v0.54.0` | Implemented |
| Build & Dev Infra | GNU Make `4.4.1`, Docker Compose v2 | Implemented |
| Message broker | `rabbitmq:3.13.7-management-alpine` + `github.com/rabbitmq/amqp091-go` `v1.10.0` (ADR-003) | Implemented (W4) |
| Load Test / CI | `k6`, GitHub Actions | Planned (W5–W6) |

Lihat keputusan desain dan trade-off lengkap di [ADR-001: Arsitektur Monolith Modular dan Pemilihan Stack Awal](docs/adr/001-monolith-modular-dan-stack.md).

---

## Arsitektur (Draft W0)

Diagram berikut menggambarkan komponen yang **sudah diimplementasikan di W0**, infrastruktur dev lokal, serta jalur komponen **planned** yang belum dibangun:

```mermaid
flowchart LR
    Client["HTTP Client"] -->|"GET /healthz, /readyz"| Server["cmd/api (net/http + chi v5)"]

    subgraph Implemented_W0["Implemented (Phase W0)"]
        Config["internal/platform/config\n(env + fail-fast validation)"] -.->|"loads"| Server
        Server -->|"middleware"| MW["RequestID + ClientIP +\nAccessLog + Recoverer"]
        MW -->|"structured logs"| Logger["internal/platform/logger\n(log/slog JSON/Text)"]
        Server -->|"pgxpool + Ping"| PGAdapter["internal/platform/postgres"]
        Server -->|"go-redis + Ping"| RedisAdapter["internal/platform/redis"]
    end

    subgraph Dev_Infra["Dev Infrastructure (Docker Compose)"]
        PG[("PostgreSQL 16.16-alpine\n:5436 -> 5432\nvolume: postgres_data")]
        RD[("Redis 7.4.12-alpine\n:6382 -> 6379")]
        Migrate["golang-migrate CLI\nmigrations/*.sql"] -->|"up / down / version"| PG
    end

    PGAdapter -->|"TCP"| PG
    RedisAdapter -->|"TCP"| RD

    subgraph Planned_W1_W4["Planned (Not Implemented in W0)"]
        Domains["internal/catalog, reservation, order\n(W1–W3)"]
        MQ["RabbitMQ + Outbox Relay + cmd/worker\n(W4)"]
    end

    Server -.->|"planned"| Domains
    Domains -.->|"planned"| MQ
```

---

## Struktur Repository

```text
.
├── .githooks/                  # Git hooks lokal (pre-commit: gofmt, goimports, make lint)
├── .github/
│   ├── ISSUE_TEMPLATE/bug.md   # Template laporan bug
│   └── pull_request_template.md
├── cmd/
│   ├── api/                    # Entrypoint HTTP API (main.go, main_test.go)
│   ├── paysim/                 # Payment gateway simulator (W3-03)
│   └── worker/                 # Placeholder entrypoint queue worker (doc.go)
├── deploy/
│   ├── docker-compose.dev.yml  # Postgres 16.16-alpine, Redis 7.4.12-alpine & paysim dev
│   └── paysim.Dockerfile       # Image distroless untuk payment simulator
├── docs/
│   └── adr/
│       └── 001-monolith-modular-dan-stack.md
├── internal/
│   ├── app/                    # Perakitan API & worker, dipakai cmd/api, cmd/worker, dan suite e2e
│   ├── catalog/                # Domain katalog (placeholder doc.go, W1)
│   ├── order/                  # Checkout transaksional, webhook pembayaran, order expiry sweeper (W3)
│   │   └── payment/            # Client HTTP payment gateway (timeout, tanpa DefaultClient)
│   ├── paysim/                 # Intent store (idempoten), dispatcher webhook (retry, chaos)
│   ├── reconcile/              # Rekonsiliasi stok Redis vs PostgreSQL + endpoint admin (W3-05)
│   ├── reservation/            # Domain reservasi (placeholder doc.go, W1-2)
│   └── platform/               # Adapter shared infra
│       ├── config/             # Parsing & validasi env
│       ├── httpserver/         # Chi router, middleware, health/readiness, graceful shutdown
│       ├── logger/             # Wrapper log/slog
│       ├── postgres/           # pgxpool wrapper & sanitasi error
│       ├── redis/              # go-redis wrapper & sanitasi error
│       └── webhooksig/         # Tanda tangan & verifikasi HMAC-SHA256 webhook (timestamp + raw body)
├── loadtest/                   # Load test k6: war.js, stack terisolasi, hasil (RIZ-37)
├── test/
│   └── e2e/                    # Suite end-to-end checkout & pembayaran (-tags=e2e, `make test-e2e`)
├── migrations/
│   ├── 000001_init.up.sql      # Baseline migration (SELECT 1)
│   └── 000001_init.down.sql    # Rollback baseline migration
├── scripts/                    # Placeholder utility scripts
├── .editorconfig
├── .env.example                # Contoh konfigurasi env tanpa secret asli
├── .gitattributes              # Normalisasi line ending LF
├── .gitignore
├── .golangci.yml               # Konfigurasi golangci-lint v1.64.8
├── go.mod
├── go.sum
├── LICENSE
├── Makefile
└── README.md
```

---

## Prasyarat & Instalasi Tooling

1. **Go `1.26.2`** ([go.dev/dl](https://go.dev/dl/))
2. **Docker & Docker Compose v2** (Docker Desktop di Windows/macOS atau Docker Engine di Linux)
3. **GNU Make `4.4.1`**
   - Windows: `winget install --id ezwinports.make --exact`
   - Linux/macOS: tersedia lewat package manager (`apt`/`brew`)
4. **C Compiler (`gcc`) untuk `go test -race`:**
   - Windows: MSYS2 UCRT64 (`C:\msys64\ucrt64\bin\gcc.exe`) — `Makefile` otomatis mengaktifkan `CGO_ENABLED=1` dan menambahkan path tersebut di Windows.
5. **CLI Quality & Migration Tools:**
   - `golangci-lint` `v1.64.8`
   - `goimports` `v0.54.0`: `go install golang.org/x/tools/cmd/goimports@v0.54.0`
   - `golang-migrate` CLI (`migrate` dengan tag `postgres`)

Aktifkan Git hooks lokal setelah clone:

```sh
git config core.hooksPath .githooks
```

---

## Setup Environment (`.env.example`)

Pada clone baru, `Makefile` otomatis membaca `.env` jika ada, atau fallback ke `.env.example` tanpa menimpa environment variable yang sudah di-export di shell.

Jika ingin menyesuaikan konfigurasi lokal sendiri:

```sh
cp .env.example .env
```

Daftar variabel di `.env.example`:

| Variabel | Default di `.env.example` | Wajib | Keterangan |
|---|---|---|---|
| `APP_ENV` | `dev` | Ya | `dev`, `staging`, atau `prod`. Route `/debug/slow` **hanya aktif saat `APP_ENV=dev`**. |
| `HTTP_PORT` | `8082` | Ya | Port HTTP API (default `8082` menghindari bentrok port `8080` lokal). |
| `SHUTDOWN_TIMEOUT` | `15s` | Default `15s` | Batas waktu graceful shutdown untuk request aktif. |
| `LOG_LEVEL` | `debug` | Default `info` | `debug`, `info`, `warn`, atau `error`. |
| `LOG_FORMAT` | `json` | Opsional | `json` atau `text` (kosong: `text` di `dev`, `json` di `prod`). |
| `POSTGRES_PORT` | `5436` | Compose override | Port host PostgreSQL (default `5436` menghindari bentrok `5432` lokal; port container tetap `5432`). |
| `POSTGRES_USER` | `warticket` | Compose | User dev PostgreSQL. |
| `POSTGRES_PASSWORD` | `warticket` | Compose | Password dummy dev PostgreSQL. |
| `POSTGRES_DB` | `warticket` | Compose | Nama database PostgreSQL. |
| `DATABASE_URL` | `postgres://warticket:warticket@localhost:5436/warticket?sslmode=disable` | Ya | DSN koneksi PostgreSQL untuk aplikasi & `migrate`. |
| `DB_MAX_CONNS` / `DB_MIN_CONNS` | `10` / `2` | Default `10`/`2` | Ukuran pool `pgxpool`. |
| `DB_MAX_CONN_LIFETIME` | `30m` | Default `30m` | Umur maksimum koneksi pool. |
| `DB_PING_TIMEOUT` | `3s` | Default `3s` | Timeout ping PostgreSQL saat startup. |
| `REDIS_PORT` | `6382` | Compose override | Port host Redis (default `6382` menghindari bentrok `6379` lokal; port container tetap `6379`). |
| `REDIS_URL` | `redis://localhost:6382/0` | Ya | URL koneksi Redis untuk aplikasi. |
| `REDIS_PING_TIMEOUT` | `2s` | Default `2s` | Timeout ping Redis saat startup. |
| `READINESS_TIMEOUT` | `1s` | Default `1s` | Timeout probe `/readyz` ke PostgreSQL dan Redis. |
| `AMQP_URL` | `amqp://warticket:warticket@localhost:5672/` | Ya | Koneksi RabbitMQ API & worker (W4). Dihubungkan di latar belakang dengan reconnect otomatis; API tetap melayani saat broker mati. URL berisi kredensial dan tidak pernah dicatat di log. |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `warticket` / `warticket` | Default | User yang dibuat container RabbitMQ Compose (user `guest` bawaan hanya boleh dari localhost di dalam container). Harus cocok dengan `AMQP_URL`. |
| `RABBITMQ_PORT` / `RABBITMQ_MANAGEMENT_PORT` | `5672` / `15672` | Default | Port host AMQP dan management UI (`http://localhost:15672`). |
| `JWT_SECRET` | `dev-only-change-me-in-production` | Ya | Secret placeholder dev (ganti di non-dev; jangan commit secret asli). |
| `RESERVATION_TTL` | `10m` | Default `10m` | Durasi hold reservasi (dipakai mulai W1–2). |
| `OUTBOX_POLL_INTERVAL` / `OUTBOX_BATCH_SIZE` | `500ms` / `100` | Default | Relay outbox di `cmd/worker`: interval polling dan jumlah baris per transaksi (1–1000). Event sampai di RabbitMQ < 1 s setelah commit. |
| `OUTBOX_PUBLISH_TIMEOUT` | `5s` | Default | Batas tunggu publisher confirm per pesan; gagal → baris tetap tertunda (`attempts`, `last_error`) dan dicoba lagi. |
| `OUTBOX_RETENTION` / `OUTBOX_CLEANUP_INTERVAL` | `168h` / `1h` | Default | Baris outbox yang sudah terkirim dihapus setelah 7 hari, dicek tiap jam. |
| `SMTP_HOST` / `SMTP_PORT` | `localhost` / `1025` | Default (Mailpit) | SMTP untuk email e-tiket dari `cmd/worker`. Mailpit menangkap semua email; UI di `http://localhost:8025` (`MAILPIT_UI_PORT`). |
| `SMTP_FROM` / `SMTP_TLS_POLICY` | `WarTicket <tiket@warticket.local>` / `opportunistic` | Default | Pengirim email (alamat polos atau `Name <alamat>`) dan kebijakan TLS: `none`, `opportunistic` (STARTTLS bila ada), `mandatory`. |
| `SMTP_TIMEOUT` / `TICKET_EMAIL_LEASE` | `10s` / `2m` | Default | Batas satu pengiriman SMTP dan lama satu consumer memegang hak mengirim email sebuah order (harus > `SMTP_TIMEOUT`). |
| `MQ_RETRY_DELAYS` | `5s,30s,2m` | Default | Jeda sebelum retry ke-1/2/3 pesan yang gagal (W4-06); setelah itu pesan masuk `<antrean>.dlq`. Harus naik, 1–5 nilai, 100 ms–1 jam, dan jumlahnya harus lebih panjang dari `TICKET_EMAIL_LEASE`. |
| `QUEUE_ADMIT_RATE` | `50` | Default | Pembeli yang diloloskan waiting room per detik per event (W5-01); admin bisa override per event. 1–100.000. |
| `QUEUE_ADMIT_INTERVAL` | `1s` | Default | Seberapa sering worker menjalankan admission; laju tidak bergantung padanya. 10 ms–1 m. |
| `QUEUE_ADMISSION_TTL` | `5m` | Default | Masa berlaku admission dan `X-Queue-Token`. 10 s–1 jam. |
| `RATE_LIMIT_RESERVATION` | `5/1m` | Default | Rate limit `POST /v1/reservations` per user (W5-02), format `<request>/<window>`: ledakan `<request>`, lalu `<request>` per `<window>`. |
| `RATE_LIMIT_QUEUE_JOIN` | `10/1m` | Default | Rate limit join waiting room per IP klien. |
| `RATE_LIMIT_CATALOG` | `60/1m` | Default | Rate limit `GET /v1/events` dan `GET /v1/events/{id}` per IP klien. |
| `TRUSTED_PROXIES` | *(kosong)* | Opsional | CIDR reverse proxy yang `X-Forwarded-For`-nya dipercaya. Kosong = IP klien adalah TCP peer, header proxy diabaikan. |
| `PPROF_ADDR` | *(kosong)* | Opsional | Menyalakan `net/http/pprof` (API dan worker) di listener terpisah, mis. `127.0.0.1:6060`. Hanya alamat loopback yang diterima; tidak pernah di router API. Kosong = mati. |
| `RECONCILE_INTERVAL` | `1m` | Default `1m` | Interval rekonsiliasi stok Redis vs PostgreSQL di `cmd/worker` (juga dijalankan saat startup API dan worker). Key stok yang hilang kembali ≤ 1 interval; selisih hanya dilaporkan. Lihat ADR-002 §7. |
| `SWEEPER_INTERVAL` / `SWEEPER_BATCH_SIZE` | `5s` / `100` | Default `5s`/`100` | Interval & batch sweeper reservasi dan sweeper order kedaluwarsa di `cmd/worker`. |
| `IDEMPOTENCY_TTL` / `IDEMPOTENCY_LOCK_TIMEOUT` / `IDEMPOTENCY_CLEANUP_INTERVAL` | `24h` / `60s` / `1h` | Default | Masa berlaku key, batas `IN_PROGRESS` stale, frekuensi cleanup (`docs/design/idempotency.md`). |
| `ORDER_PAYMENT_TTL` | `15m` | Default `15m` | Batas bayar order `PENDING_PAYMENT` (`pay_before`); lewat batas → `EXPIRED`, stok kembali. |
| `PAYMENT_BASE_URL` | `http://localhost:8090` | Default | Base URL payment gateway (payment simulator `W3-03`). |
| `PAYMENT_CALLBACK_URL` | `http://host.docker.internal:8082/v1/webhooks/payment` | Default kode `http://localhost:8082/...` | URL webhook yang dikirim ke gateway saat membuat payment intent. `host.docker.internal` dipakai karena simulator berjalan di container; pakai `localhost` bila simulator dijalankan dengan `make run-paysim`. |
| `PAYMENT_TIMEOUT` | `5s` | Default `5s` | Timeout total tiap panggilan ke gateway (checkout tidak menunggu selamanya). |
| `PAYMENT_WEBHOOK_SECRET` | `dev-only-paysim-...` | **Wajib** untuk API dan simulator, ≥ 32 byte | Secret HMAC bersama simulator dan API (API menolak start bila kosong/terlalu pendek). Ganti di luar dev; tidak pernah di-log. |
| `PAYSIM_PORT`, `AUTO_PAY`, `DUPLICATE_RATE`, `FAIL_RATE`, `DELAY_MAX`, `WEBHOOK_MAX_ATTEMPTS` | `8090`, `false`, `0.1`, `0`, `3s`, `5` | Default | Konfigurasi simulator; lihat [Payment Gateway Simulator](#payment-gateway-simulator-paysim). |

---

## Menjalankan Proyek Secara Lokal

Dari clone bersih, jalankan berurutan:

```sh
# 1. Nyalakan PostgreSQL, Redis, RabbitMQ, Mailpit & paysim (tunggu status healthy)
make compose-up

# 2. Verifikasi kesiapan container
make db-ready

# 3. Jalankan migrasi database awal dan cek versinya
make migrate-up
make migrate-status

# 4. Jalankan HTTP API server
make run
```

Verifikasi endpoint:

```sh
# Liveness
curl -i http://localhost:8082/healthz
# -> HTTP/1.1 200 OK {"status":"ok"}

# Readiness (cek PostgreSQL & Redis dalam 1s)
curl -i http://localhost:8082/readyz
# -> HTTP/1.1 200 OK {"status":"ready"}
```

Uji degradasi readiness (contoh mematikan Redis):

```sh
docker compose --env-file .env.example -f deploy/docker-compose.dev.yml stop redis
curl -i http://localhost:8082/readyz
# -> HTTP/1.1 503 Service Unavailable {"status":"unavailable"}

docker compose --env-file .env.example -f deploy/docker-compose.dev.yml start redis
```

Endpoint dev-only untuk uji graceful shutdown (`APP_ENV=dev` saja):
- `GET /debug/slow` menunda respons 5 detik sebelum mengembalikan `200 OK {"status":"completed"}`.
- Ketika `APP_ENV=prod` atau `APP_ENV=staging`, route `/debug/slow` tidak didaftarkan (`404 Not Found`).

---

## Payment Gateway Simulator (`paysim`)

`cmd/paysim` meniru payment gateway yang **sengaja tidak ramah**: webhook datang terlambat, kadang dobel, kadang gagal
dikirim lalu di-retry. Simulator ini alat dev/test, bukan sistem pembayaran: intent disimpan di memori dan hilang saat
restart.

```sh
make compose-up                      # Postgres, Redis, dan paysim (port 8090)
# atau tanpa Docker: make run-paysim (ubah PAYMENT_CALLBACK_URL ke http://localhost:8082/...)
```

| Endpoint | Fungsi |
|---|---|
| `POST /intents` | Body `{"order_id","amount","callback_url"}` → `201 {"payment_ref","order_id","amount","status"}`. |
| `POST /intents/{ref}/pay?result=success\|failed` | Simulasi user membayar → `202 {"payment_ref","status","event_id"}`; webhook dijadwalkan. Tanpa `result`, `FAIL_RATE` yang menentukan. Intent hanya bisa dibayar sekali (`409`). |
| `GET /healthz` | Health check (dipakai Docker Compose lewat `paysim -healthcheck`). |

**Idempotensi intent (keputusan C6).** Header `Idempotency-Key` (API mengirim `order_id`) dipetakan ke tepat satu intent.
Key + payload sama → intent yang sama (`200`, `Idempotent-Replayed: true`), juga bila request pertama time out di sisi
API. Key sama + payload beda → `422 IDEMPOTENCY_KEY_REUSED`. Tanpa key, setiap request membuat intent baru.

**Webhook.** `POST {callback_url}` dengan body
`{"event_id","payment_ref","order_id","status":"PAID|FAILED","amount","paid_at"}` (`paid_at` = `null` untuk `FAILED`).
Header `X-Timestamp` (Unix detik) dan `X-Signature = hex(hmac_sha256(PAYMENT_WEBHOOK_SECRET, timestamp + "." + body))`.
Penerima wajib memverifikasi dari **raw body**, memakai `hmac.Equal`, dan menolak timestamp yang berbeda > 5 menit
(`internal/platform/webhooksig`). Respons non-2xx atau error jaringan di-retry sampai `WEBHOOK_MAX_ATTEMPTS` kali dengan
backoff eksponensial (`WEBHOOK_BACKOFF` × 2ⁿ, maks 30 detik). Setiap percobaan ditandatangani ulang dengan timestamp baru;
body dan `event_id` tidak berubah.

**Penerima di API (`RIZ-24`).** `POST /v1/webhooks/payment` memverifikasi tanda tangan (gagal → `401`), mencatat
`event_id` di `processed_webhooks` (delivery ulang → `200 {"status":"duplicate"}`), lalu menerapkan event dalam satu
transaksi: `PAID` → order `PAID` dan `sold += qty` tepat sekali; `FAILED` → order `FAILED` dan stok kembali ke Redis;
`PAID` untuk order yang sudah `EXPIRED` → `PAID_AFTER_EXPIRY` (refund, tanpa menjual tiket). Payload yang tidak cocok
dengan order (amount, order, `payment_ref`) tidak mengubah apa pun. Tabel transisi lengkap:
[`docs/design/reservation-flow.md`](docs/design/reservation-flow.md#2-order-state-machine).

| Mode chaos | Default | Efek |
|---|---|---|
| `AUTO_PAY=true` | `false` | Intent baru langsung dibayar (untuk load test); hasilnya mengikuti `FAIL_RATE`. |
| `DUPLICATE_RATE` | `0.1` | Peluang webhook dikirim **2×** dengan `event_id` dan body yang sama, masing-masing dengan delay acak sendiri. |
| `FAIL_RATE` | `0` | Peluang pembayaran tanpa `result` eksplisit menjadi `FAILED`. |
| `DELAY_MAX` | `3s` | Delay acak seragam `[0, DELAY_MAX)` sebelum setiap pengiriman, sehingga webhook bisa datang telat atau tertukar urutannya. |

Contoh: `DUPLICATE_RATE=1 FAIL_RATE=0.3 make compose-up` membuat setiap webhook dobel dan ~30% pembayaran gagal.

---

## Perintah Makefile

Jalankan `make` atau `make help` untuk melihat daftar target lengkap:

| Target | Fungsi |
|---|---|
| `make compose-up` | Menyalakan container dev Postgres, Redis, RabbitMQ & payment simulator dan menunggu hingga `healthy` |
| `make compose-down` | Menghentikan container dev (named volume `postgres_data` dan `rabbitmq_data` tetap tersimpan) |
| `make compose-logs` | Melihat log container dev |
| `make db-ready` | Cek `pg_isready` dan `redis-cli ping` di dalam container |
| `make migrate-up` | Menjalankan semua migrasi `up` |
| `make migrate-down` | Rollback 1 migrasi terakhir (`down 1`) |
| `make migrate-status` | Menampilkan versi migrasi saat ini |
| `make migrate-new name=...` | Membuat pasangan file migrasi `up` & `down` baru |
| `make psql` / `make redis-cli` | Membuka shell interaktif PostgreSQL / Redis di container |
| `make run` | Menjalankan `cmd/api` dengan memuat `.env` / `.env.example` |
| `make run-paysim` | Menjalankan payment simulator `cmd/paysim` lokal tanpa Docker |
| `make verify-summary` | Membandingkan rekap `sales_summary` dengan hitungan langsung dari order `PAID`; exit 1 dan tabel selisih bila berbeda (jalankan setelah antrean kosong) |
| `make mq-ping` | Menerbitkan satu pesan uji ke RabbitMQ (menunggu publisher confirm); worker mencatat `diagnostics ping consumed` dengan `message_id` yang sama |
| `make build` | Build binary ke `bin/` |
| `make test` | Menjalankan unit test (`-race -coverprofile=coverage.out`, cepat, tanpa Docker) |
| `make cover` | Menampilkan ringkasan coverage per fungsi dan menghasilkan `coverage.html` |
| `make test-integration` | Menjalankan integration test Testcontainers (`-tags=integration`, otomatis nyalakan Postgres, Redis & RabbitMQ, hanya butuh Docker) |
| `make test-resilience` | Suite ketahanan W4-07 saja (`-race`): worker dihentikan di tengah, RabbitMQ di-restart, pesan dobel, pesan rusak; Postgres, Redis, RabbitMQ & Mailpit Testcontainers (< 2 menit) |
| `make test-e2e` | Menjalankan suite end-to-end checkout (`-tags=e2e`): API asli via `httptest`, payment simulator, worker, Postgres & Redis Testcontainers (hanya butuh Docker, < 1 menit) |
| `make run-worker` | Menjalankan `cmd/worker` (sweeper reservasi expired) dengan memuat `.env` / `.env.example` |
| `make sqlc` | Generate kode SQL type-safe via `sqlc` (`v1.31.1`) |
| `make seed` | Seed data dev (2 event + 1 admin + 3 user, idempoten) |
| `make loadtest-seed` | Stack load test baru yang kosong (project Compose `warticket-loadtest`, bukan DB dev) + event 1.000 tiket + 5.000 pembeli bertoken (`LT_USERS`, `LT_CATEGORIES`) |
| `make loadtest-run` | Skenario war k6 (`VUS=`, `RUN=`); ringkasan ke `loadtest/results/` |
| `make loadtest-verify` | Cek data akhir (tepat terjual, tanpa oversell/tiket dobel, outbox 0); exit 1 bila gagal |
| `make loadtest-down` | Matikan proses dan container load test |
| `make lint` | Menjalankan `golangci-lint` (`v1.64.8`) |
| `make fmt` | Menjalankan `gofmt` dan `goimports` (`v0.54.0`) |
| `make tidy` | Menjalankan `go mod tidy` |

Untuk menghapus volume data PostgreSQL secara eksplisit:

```sh
docker compose --env-file .env.example -f deploy/docker-compose.dev.yml down -v
```

---

## Testing, Linting & Git Hooks

```sh
make lint               # golangci-lint v1.64.8
make test               # unit test dengan race detector & coverage.out (tanpa Docker)
make cover              # ringkasan coverage per fungsi + coverage.html
make test-integration   # integration test Testcontainers (Postgres 16.16 + Redis 7.4.12, hanya butuh Docker)
make test-e2e           # e2e checkout: API + paysim + worker lewat HTTP (hanya butuh Docker)
make build              # kompilasi bin/api(.exe) & bin/worker(.exe)
```

### Perbedaan `make test` vs `make test-integration`

| Aspek | `make test` (Unit Test) | `make test-integration` (Integration Test) |
|---|---|---|
| Build tag | Default (tanpa tag) | `-tags=integration` |
| Dependensi eksternal | Tidak butuh Docker, Postgres, atau Redis (memakai mock / in-memory store) | Hanya butuh Docker daemon aktif (tidak perlu `make compose-up` manual) |
| Infrastruktur | In-memory | Testcontainers otomatis menyalakan `postgres:16.16-alpine` (dengan migrasi `golang-migrate`) & `redis:7.4.12-alpine` sekali per package, lalu membersihkan container saat selesai |
| Cakupan uji | Logika domain, validasi, state machine, HTTP handler, 100 vs 10 concurrency race (`internal/reservation` 75.6%, `internal/auth` 75.5%, `internal/catalog` 70.5%) | Constraint DB `CHECK (sold <= quota)`, `WithTx` commit/rollback, Redis Lua 1.000 goroutine vs 100 stok, alur end-to-end auth → katalog → reservasi, dan 2 instance sweeper paralel pada 200 reservasi expired |

### Suite e2e (`make test-e2e`)

`test/e2e` menjalankan sistem utuh di dalam proses test: router API dari `internal/app` (perakitan yang sama dengan
`cmd/api`) di `httptest.NewServer`, payment simulator `internal/paysim` yang mengirim webhook bertanda tangan kembali ke
API, dan loop worker asli (`app.RunWorker`, sweeper tiap 100 ms). Setiap test memulai dari database dan Redis kosong,
membuat event lewat endpoint admin, mendaftarkan pembeli lewat `/v1/auth`, dan diakhiri cek invariant
`sold + stok Redis + HELD + PENDING_PAYMENT = quota` setelah semua webhook tertunda terkirim dan worker berhenti. Menunggu
pekerjaan asinkron memakai polling dengan batas waktu, bukan `sleep`.

Suite ini sengaja tanpa `-race`: bcrypt cost 12 (pure Go) butuh ~5 detik per hash di bawah race detector
(~0,4 detik tanpa), sehingga suite akan jauh melewati batas 2 menit. Kode yang sama sudah berjalan dengan `-race` di
`make test` dan `make test-integration`. Hubungan test dengan edge case ada di
[`docs/design/reservation-flow.md` §4](docs/design/reservation-flow.md).

### Ketahanan (`make test-resilience`)

Klaim "tidak ada event yang hilang" dibuktikan oleh [`test/resilience`](test/resilience/resilience_test.go) (W4-07):
worker asli (`app.RunWorker`: relay outbox, consumer `order.paid`, retry & DLQ) berjalan di dalam proses test melawan
PostgreSQL, Redis, RabbitMQ dan Mailpit (Testcontainers), lalu diganggu:

| Skenario | Hasil yang dicek |
|---|---|
| 200 order dibayar, worker dihentikan setelah ±50 pesan lalu dinyalakan lagi | 200 order punya tiket sejumlah qty-nya, tidak ada yang dobel, 200 email |
| RabbitMQ di-restart di tengah relay; 50 order dibayar saat broker mati | semua event akhirnya terkirim dan diproses |
| `order.paid` yang sama di-publish ulang 3× secara manual | tiket, email dan rekap tidak berubah |
| Pesan rusak di antara order normal | masuk DLQ setiap consumer pada percobaan pertama (`permanent`); order lain tetap diproses |

Setiap skenario diakhiri cek yang sama: jumlah tiket = jumlah qty order `PAID` (per order), rekap `sales_summary` =
hitungan langsung, outbox pending = 0, satu email dan satu konfirmasi per order, antrean kosong. Menunggu memakai
polling dengan batas waktu. Jaminannya *at-least-once delivery + consumer idempoten = efektif sekali* untuk tiket,
konfirmasi dan rekap; email at-least-once dengan `Message-ID` tetap (keputusan C6). Suite ini juga ikut di
`make test-integration`.

Pre-commit hook di `.githooks/pre-commit` berjalan otomatis saat `git commit` (setelah `git config core.hooksPath .githooks`), memblokir file Go yang belum terformat `gofmt`/`goimports`, dan menjalankan `make lint`.

---

## Troubleshooting

- **Bentrok port lokal (`5432`, `6379`, `8080`):** `.env.example` menggunakan port dev default `POSTGRES_PORT=5436`, `REDIS_PORT=6382`, dan `HTTP_PORT=8082`. Jika ingin port lain, cukup buat `.env` atau override di environment (`REDIS_PORT=6390 make compose-up`) tanpa mengedit `deploy/docker-compose.dev.yml`. Jangan lupa sesuaikan `DATABASE_URL` / `REDIS_URL` jika mengubah `POSTGRES_PORT` / `REDIS_PORT`.
- **`go: -race requires cgo` di Windows:** Pastikan `gcc` tersedia (misalnya MSYS2 UCRT64 di `C:\msys64\ucrt64\bin\gcc.exe`) dan jalankan lewat `make test` yang otomatis menyetel `CGO_ENABLED=1`.
- **RabbitMQ `ACCESS_REFUSED`:** user `guest` hanya bisa login dari localhost di dalam container. Pakai user dari `RABBITMQ_USER`/`RABBITMQ_PASSWORD` di `AMQP_URL`. User baru hanya dibuat saat volume `rabbitmq_data` masih kosong; setelah mengganti kredensial, ubah user lewat management UI atau `rabbitmqctl`.
- **Webhook paysim tidak sampai ke API di WSL:** container paysim memanggil `host.docker.internal:8082`, yang di Docker Desktop + WSL mengarah ke host Windows, bukan ke proses API di distro WSL (log paysim: `connect: connection refused`). Jalankan paysim di host: `PAYSIM_PORT=8091 make run-paysim`, lalu API dengan `PAYMENT_BASE_URL=http://localhost:8091 PAYMENT_CALLBACK_URL=http://localhost:8082/v1/webhooks/payment make run`.
- **Line ending di Windows (`core.autocrlf=true`):** Repo memakai `.gitattributes` (`* text=auto eol=lf`) dan `.editorconfig` (`end_of_line = lf`) agar `Makefile`, `.githooks/pre-commit`, dan file Go tetap menggunakan `LF` di Windows maupun Linux.

---

## E-tiket & Email (`RIZ-30`)

Setelah webhook menandai order `PAID`, event `order.paid` (outbox → relay → RabbitMQ) diproses dua consumer di
`cmd/worker` (`internal/ticket`):

- **`order.paid.ticket`** membuat satu tiket per kursi (kode 16 karakter base32 dari `crypto/rand`, QR PNG) dalam satu
  transaksi bersama baris `processed_messages`, lalu **setelah commit** mengirim satu email berisi semua kode dan QR
  (inline + lampiran) ke pembeli.
- **`order.paid.confirm`** mencatat `orders.confirmed_at`.
- **`GET /v1/orders/{id}/tickets`** (JWT, hanya pemilik order; selain itu `404`) menampilkan tiket, `confirmed_at`, dan
  `email_sent_at`.

Pesan yang sama dikirim berkali-kali tetap menghasilkan tiket sekali dan email sekali. Email yang gagal dikirim tidak
menggandakan tiket: email dicoba lagi saat pesan dikirim ulang. Detail: [`docs/events.md`](docs/events.md#consumer-orderpaid-w4-04).

```sh
make compose-up && make run-worker          # worker mengonsumsi order.paid.*
# bayar sebuah order (lihat paysim di atas), lalu buka http://localhost:8025
```

![Email e-tiket di Mailpit](docs/images/mailpit-eticket.png)

**Rekap penjualan (`RIZ-31`).** Consumer ketiga, `order.paid.report`, menjaga read model `sales_summary` (tiket
terjual, pendapatan, jumlah order per event dan kategori). Admin membacanya lewat
`GET /v1/admin/events/{id}/summary`; `make verify-summary` membandingkannya dengan hitungan langsung dari order `PAID`
(exit 1 bila berbeda), misalnya setelah load test.

**Retry & DLQ (`RIZ-32`).** Pesan yang gagal karena gangguan sementara dicoba lagi setelah 5 s, 30 s, lalu 2 m
(`MQ_RETRY_DELAYS`, + jitter ≤ 20%) lewat antrean delay ber-TTL; setelah itu, atau langsung bila error permanen
(payload rusak), pesan masuk `<antrean>.dlq` beserta alasan dan error terakhir. Admin melihat isinya dengan
`GET /v1/admin/dlq/{queue}` dan memindahkannya kembali dengan `POST /v1/admin/dlq/{queue}/replay` setelah penyebabnya
diperbaiki; consumer idempoten, jadi replay tidak menggandakan tiket atau email. Alur, header, dan runbook:
[`docs/messaging.md` § Retry & DLQ](docs/messaging.md#retry--dlq-w4-06).

---

## Waiting Room (`RIZ-34`)

`POST /v1/reservations` hanya menerima request yang membawa `X-Queue-Token`: pembeli join antrean event, worker
meloloskan `QUEUE_ADMIT_RATE` pembeli per detik sesuai urutan join, lalu status antrean memberi token bertanda tangan
yang terikat ke user dan event, berlaku 5 menit, dan hanya bisa dipakai untuk satu reservasi sukses. Saat stok semua
kategori habis, admission berhenti dan yang masih antre melihat `SOLD_OUT`. Detail desain, kunci Redis dan
keputusan: [`docs/design/waiting-room.md`](docs/design/waiting-room.md).

```mermaid
flowchart LR
    U[Pembeli] -->|"POST /v1/events/{id}/queue/join"| Q[("Redis ZSET queue:{event}<br/>urutan join")]
    W["Worker: admission job<br/>tiap 1 s, ≤ ADMIT_RATE/detik"] -->|ZPOPMIN| Q
    W -->|"admit:{event}:{user} TTL 5 m"| A[(Admission)]
    W -.->|stok semua kategori = 0| S[SOLD_OUT, antrean berhenti]
    U -->|"GET .../queue/status (Retry-After)"| A
    A -->|admission_token| U
    U -->|"POST /v1/reservations + X-Queue-Token"| M{"Token sah, milik user,<br/>event cocok, belum dipakai?"}
    M -->|ya| R[Reservasi HELD]
    M -->|tidak| F[403]
```

## Rate Limit (`RIZ-35`)

Token bucket di Redis (Lua atomik, jam dari `redis.call('TIME')`), jadi batasnya sama walau API berjalan di
beberapa instance. Aturan dikonfigurasi di satu tempat (`app.RateLimitRules`, env `RATE_LIMIT_*`):

| Aturan | Endpoint | Default | Kunci |
|---|---|---|---|
| `reservation` | `POST /v1/reservations` | 5 / menit | user |
| `queue_join` | `POST /v1/events/{id}/queue/join` | 10 / menit | IP klien |
| `catalog` | `GET /v1/events`, `GET /v1/events/{id}` | 60 / menit | IP klien |

Melebihi batas → `429 RATE_LIMITED` dengan `Retry-After`; setiap respons yang dibatasi membawa `RateLimit-Limit`,
`RateLimit-Remaining` dan `RateLimit-Reset`. IP klien adalah TCP peer; `X-Forwarded-For` hanya dibaca bila peer
termasuk `TRUSTED_PROXIES`. Redis mati → request diteruskan dan dicatat ERROR (fail-open). Alasan dan trade-off:
[ADR-004](docs/adr/004-rate-limiting.md).

## Dashboard Admin (`RIZ-36`)

Buka `http://localhost:8082/admin`, masuk dengan akun admin, pilih event. Halaman memanggil
`GET /v1/admin/events/{id}/stats` tiap 2 detik dan menampilkan:
- sisa stok Redis vs PostgreSQL per kategori;
- antrean (`ZCARD queue:{event}`) dan jumlah admitted;
- reservasi `HELD`;
- order per status;
- isi DLQ;
- selisih rekonsiliasi terakhir.

Tombolnya memakai endpoint admin yang sudah ada: replay DLQ, cek/perbaiki stok (rekonsiliasi), dan ubah `ADMIT_RATE`.

Detail pengamanan dan performa:
- Statistik dihitung paling banyak sekali per detik per event (cache Redis 1 s, header `X-Cache: HIT|MISS`), jadi polling tidak menambah beban saat load test.
- Halaman `/admin` hanya kerangka tanpa data. Semua data dan aksi lewat endpoint khusus admin: 401 tanpa token, 403 untuk user biasa.
- Halaman dikirim dengan CSP ketat (hanya skrip dari origin sendiri) dan merender data sebagai teks.
- p95 endpoint stats yang diukur di integration test (Testcontainers, `-race`): **4,5 ms** bila dihitung ulang setiap kali, **1,1 ms** dari cache (target issue < 50 ms).

![Dashboard admin saat penjualan berjalan](docs/assets/admin-dashboard.png)

*Tangkapan dari stack dev: 80 pembeli simulasi melewati waiting room (`ADMIT_RATE` 3/detik), reservasi, checkout dan pembayaran. Angkanya bergerak di setiap polling: stok Redis 27 → 20 → 14, terjual 18 → 25 → 27.*

## Workflow Pengembangan & Roadmap

- **Alur issue:** 1 issue Linear = 1 branch dari `main` memakai nama branch Linear (`rizqsyafriano/riz-...`) → commit kecil berformat Conventional Commits (`type(scope): imperative summary`) → PR menggunakan `.github/pull_request_template.md` → squash merge ke `main` → hapus branch.
- **Roadmap Milestone:**
  - **W0 · Setup & fondasi** *(Selesai)* — Repo, tooling, config, slog, graceful shutdown, Compose dev, migrasi awal, README, ADR-001.
  - **W1–2 · Katalog & reservasi** *(Selesai)* — Skema DB (`docs/database-schema.md`), repository `pgx`+`sqlc`+`WithTx`, katalog API, JWT auth, desain reservasi (`docs/design/reservation-flow.md`, `docs/adr/002-stok-atomik-di-redis.md`), stok atomik Redis Lua, API reservasi 10m hold, sweeper `cmd/worker`, unit test ≥ 70% (`-race`), Testcontainers integration suite.
  - **W3 · Checkout idempotent & pembayaran** *(Selesai)* — Idempotency-Key (`docs/design/idempotency.md`) checkout transaksional `POST /v1/checkout`, payment simulator `cmd/paysim`, webhook pembayaran `POST /v1/webhooks/payment`, rekonsiliasi stok (ADR-002 §7), dan suite e2e `make test-e2e` selesai. Jejak requirement: `docs/engineering/W3-REQUIREMENTS-MATRIX.md`.
  - **W4 · Queue, outbox, retry & DLQ** *(selesai)* — RabbitMQ & topologi (`docs/messaging.md`, ADR-003), transactional outbox (`docs/events.md`), relay outbox (`docs/messaging.md` § Relay), consumer e-tiket + konfirmasi (§ E-tiket) rekap penjualan (`make verify-summary`), retry & DLQ (`docs/messaging.md` § Retry & DLQ), dan suite ketahanan (§ Ketahanan, `make test-resilience`) selesai. Jejak requirement: `docs/engineering/W4-REQUIREMENTS-MATRIX.md`.
  - **W5 · Waiting room, rate limit & load test** *(berjalan)* — Waiting room (`RIZ-34`, selesai: § Waiting Room), rate limit token bucket (`RIZ-35`, selesai: § Rate Limit), dashboard admin (`RIZ-36`, selesai: § Dashboard Admin), skrip k6 load test 5.000 VU (`RIZ-37`, [`loadtest/README.md`](loadtest/README.md)), tuning & hasil (`RIZ-38`, § Hasil Load Test).
  - **W6 · Docker, CI/CD & dokumentasi** — Multi-stage Dockerfile, GitHub Actions CI, OpenAPI/Swagger, rilis v1.0.0.
