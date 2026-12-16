# W3 Execution Log — Checkout Idempotent & Pembayaran

Catatan eksekusi milestone W3 (`RIZ-21` … `RIZ-26`). Diperbarui setiap issue selesai.

## Status milestone

| Issue | Judul | Status |
|---|---|---|
| RIZ-21 | W3-01 Middleware Idempotency-Key | ✅ Done (Linear Done, diverifikasi ulang 2026-12-16) |
| RIZ-22 | W3-02 Transactional Checkout API | 🟡 PR dibuka, menunggu approval merge |
| RIZ-23 | W3-03 Payment Gateway Simulator | ⬜ Belum mulai |
| RIZ-24 | W3-04 Payment Webhook | ⬜ Belum mulai |
| RIZ-25 | W3-05 Stock Reconciliation | ⬜ Belum mulai |
| RIZ-26 | W3-06 E2E Test Suite | ⬜ Belum mulai |

---

## RIZ-21 — W3-01 Middleware Idempotency-Key

- **Branch:** `rizqsyafriano/riz-21-w3-01-middleware-idempotency-key`
- **Baseline HEAD saat takeover:** `e199a16` (identik dengan `origin/main`; tidak ada commit di branch)
- **Migrasi:** `000003_idempotency_state`
- **Desain:** [`docs/design/idempotency.md`](../design/idempotency.md)

### File yang diimplementasikan

| File | Keterangan |
|---|---|
| `migrations/000003_idempotency_state.{up,down}.sql` | Kolom `status`, `lock_token`, `locked_at`, `response_headers`; `response_body` → `BYTEA`; index `created_at`; rollback aman |
| `internal/platform/idempotency/store.go` | `Store` interface + `PostgresStore` (Begin/Complete/Release/DeleteExpired) |
| `internal/platform/idempotency/middleware.go` | Middleware HTTP, `captureWriter`, SHA-256 request hash, replay |
| `internal/platform/idempotency/cleanup.go` | `RunCleanup` penghapus key kedaluwarsa |
| `internal/platform/idempotency/queries/idempotency.sql` | Query sqlc (`ClaimKey`, `ReclaimKey`, `GetKey`, `CompleteKey`, `ReleaseKey`, `DeleteExpiredKeys`) |
| `internal/platform/idempotency/db/**` | Kode hasil `sqlc generate` (`idempotencydb`) |
| `internal/platform/idempotency/middleware_test.go` | 11 unit test (store in-memory) |
| `internal/platform/idempotency/idempotency_integration_test.go` | 13 integration test (PostgreSQL asli, Testcontainers) |
| `internal/platform/config/config.go` + `_test.go` | `IDEMPOTENCY_TTL`, `IDEMPOTENCY_LOCK_TIMEOUT`, `IDEMPOTENCY_CLEANUP_INTERVAL` |
| `cmd/worker/main.go` | Goroutine cleanup + graceful shutdown (`stop()` membatalkan ctx, `wg.Wait()`) |
| `sqlc.yaml`, `.env.example`, `docs/database-schema.md` | Konfigurasi & dokumentasi pendukung |
| `internal/{auth,catalog,order,reservation}/db/models.go` | Regenerasi sqlc akibat perubahan skema `idempotency_keys` |

### Acceptance criteria

| Kriteria | Bukti |
|---|---|
| Middleware idempotency | `middleware.go` `Handler` |
| State `IN_PROGRESS` / `COMPLETED` | Kolom `status` + constraint `chk_idempotency_keys_status` |
| SHA-256 request hashing | `requestHash()` = `sha256(method \0 request-URI \0 body)` |
| TTL 24 jam | `IDEMPOTENCY_TTL=24h`; `ReclaimKey` / `DeleteExpiredKeys` |
| Replay request duplikat `COMPLETED` | `TestIntegrationSequentialReplayIsByteIdentical` |
| Header `Idempotent-Replayed: true` | `replay()`; diuji di unit + integration |
| Migrasi `000003` | Terverifikasi up/down/up (lihat di bawah) |
| Dokumentasi | `docs/design/idempotency.md` (149 baris) |

### Hasil verifikasi (dieksekusi 2026-12-16, WSL2 Ubuntu, Go 1.26.8)

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt | `gofmt -l .` | exit 0, tanpa output |
| goimports | `goimports -l -local github.com/rizzsv/warticket-flashsale .` | exit 0, tanpa output |
| go vet | `go vet ./...` | exit 0 |
| lint | `golangci-lint run ./...` (v1.64.8) | exit 0, 0 temuan |
| build | `go build ./cmd/api ./cmd/worker` + `go build ./...` | exit 0 |
| unit + race | `go test -race ./...` | PASS semua paket; `idempotency` 71.1% |
| integration + race | `go test -race -tags=integration ./...` | PASS semua paket, 0 FAIL; `idempotency` 90.7% |
| race berulang | `go test -race -tags=integration -count=5 -run 'Parallel\|Concurrent\|Racing\|ManyParallel\|Independently' ./internal/platform/idempotency/...` | exit 0, tanpa `DATA RACE` |
| sqlc sync | `sqlc generate` (v1.31.1) lalu `git status` | 0 perubahan — kode generated sinkron |
| migrasi | up 1→2→3, down 3→2, up 2→3 di container `postgres:16.16-alpine` sekali pakai | Skema kembali persis ke bentuk `000002` lalu ke `000003` |

Integration test berjalan di PostgreSQL asli (Testcontainers `postgres:16.16-alpine`), bukan mock.
Tidak ada test yang di-skip.

#### Detail verifikasi rollback `000003`

Diuji dengan data yang mencakup seluruh edge case yang disebut di komentar migrasi:

| Baris uji | Setelah `down` |
|---|---|
| `COMPLETED` + body JSON valid | **Bertahan**, `response_body` kembali `JSONB` = `{"ok": true}` |
| `IN_PROGRESS` (response NULL) | Dihapus (tidak representable di skema `000002`) |
| `COMPLETED` + body biner non-UTF8 (`\xDEADBEEF`) | Dihapus tanpa menggagalkan migrasi |

Setelah `down`: kolom `status`/`lock_token`/`locked_at`/`response_headers` hilang,
`response_code`/`response_body` kembali `NOT NULL`, index `idx_idempotency_keys_created_at` terhapus.
Setelah `up` ulang: seluruh kolom, kedua check constraint, dan index kembali ada.

### Keterbatasan & catatan

- Middleware **belum dipasang ke route mana pun**; pemasangan ke `POST /v1/checkout` adalah scope `RIZ-22`.
  `cmd/api` belum memakai paket ini — hanya `cmd/worker` (cleanup).
- Respons handler dibuffer penuh di memori sebelum dikirim. Respons > 1 MiB tetap dikirim utuh namun
  key dilepas (tidak bisa di-replay setia). Aman selama middleware hanya membungkus handler internal
  yang membalas JSON kecil.
- Penyimpanan respons dan efek bisnis bukan satu transaksi — lihat "Batasan yang diketahui" di
  `docs/design/idempotency.md`. Constraint domain (`orders.reservation_id UNIQUE`, `RIZ-22`) tetap
  menjadi pertahanan terakhir.
- Repositori **tidak punya GitHub Actions**, sehingga tidak ada CI yang bisa diverifikasi; bukti
  kualitas berasal dari gate lokal di tabel atas.
- Integrasi **Linear tidak tersedia** di sesi ini, sehingga issue tidak dapat diperbarui otomatis.

### Lingkungan

- Repositori: `/mnt/d/Dev/.../warticket-flashsale` → drive **D:**
- WSL distro `Ubuntu` BasePath: `D:\WSL\Ubuntu` → cache Go (`~/go`, `~/.cache/go-build`) berada di **D:**
- `GOTMPDIR` kosong → `/tmp` (tmpfs/RAM), bukan C:
- Docker Desktop tetap di lokasi bawaannya (`E:\docker\wsl`), tidak diubah
- Catatan: drive **C: tersisa 3.0 GB dari 207 GB (99% terpakai)** — tidak dipakai eksekusi ini, namun
  perlu diwaspadai untuk tooling Windows

### Next action

Lanjut `RIZ-22` (W3-02 Transactional Checkout API) — memasang middleware ini ke `POST /v1/checkout`,
migrasi `000004`, dan perluasan sweeper untuk order `PENDING_PAYMENT` kedaluwarsa.

---

## Verifikasi ulang RIZ-21 (sesi takeover 2026-12-16)

- Linear dibaca langsung (bukan dari ringkasan sebelumnya): status RIZ-21 masih **In Progress** walau PR #16 sudah merge.
- `main` = `origin/main` = `500aca3`, working tree bersih, tidak ada branch/PR RIZ-22.
- Baseline `main`: `go vet`, `golangci-lint` (exit 0), `go test -race ./...` (exit 0), `go test -race -tags=integration ./...`
  (13 paket `ok`, exit 0).
- Tiap acceptance criterion RIZ-21 dipetakan ke test yang lulus di PostgreSQL asli → RIZ-21 dipindah ke **Done** di Linear
  dengan komentar bukti dan link PR #16. Detail: `docs/engineering/W3-REQUIREMENTS-MATRIX.md`.

---

## RIZ-22 — W3-02 API checkout: reservasi jadi order dalam satu transaksi

- **Linear:** In Progress (dipindah dari Backlog 2026-12-16)
- **Branch:** `rizqsyafriano/riz-22-w3-02-api-checkout-reservasi-jadi-order` (dari `main` `500aca3`)
- **Migrasi:** `000004_checkout_payment_deadline` (`orders.pay_before NOT NULL`, `orders.checkout_key`,
  partial index `idx_orders_pending_pay_before`)

### File

| File | Keterangan |
|---|---|
| `internal/order/checkout.go` | `CheckoutService`: transaksi `FOR UPDATE` → order + item + `CONVERTED` → commit → payment intent |
| `internal/order/handler.go` | `POST /v1/checkout` (auth → idempotency), pemetaan 404/409/410/502 |
| `internal/order/sweeper.go` | `ExpirySweeper` order `PENDING_PAYMENT` lewat `pay_before` → `EXPIRED` + `release_once` |
| `internal/order/repository.go`, `queries/orders.sql`, `db/**` | Query checkout & sweeper (sqlc v1.31.1) |
| `internal/order/payment/client.go` | Interface `payment.Client` + `HTTPClient` (timeout, tanpa redirect, batas body) |
| `internal/platform/config/config.go` | `ORDER_PAYMENT_TTL`, `PAYMENT_BASE_URL`, `PAYMENT_CALLBACK_URL`, `PAYMENT_TIMEOUT` |
| `cmd/api/main.go`, `cmd/worker/main.go` | Wiring route checkout + middleware idempotency; goroutine order sweeper |
| `internal/testutil/containers.go` | `NewMigrator` diekspor untuk test migrasi up/down |
| Test | `checkout_test.go` (15), `handler_test.go` (6), `sweeper_test.go` (5), `payment/client_test.go` (6), `checkout_integration_test.go` (10), `internal/integration/migrations_integration_test.go` (1), `config_test.go` (+4 kasus) |
| Docs | `reservation-flow.md` (state machine, sequence Alur 3–4, edge case #2, #11–#13), `database-schema.md`, `idempotency.md`, `api-examples.http`, `README.md`, `.env.example`, matrix |

### Hasil verifikasi (WSL2 Ubuntu, Go 1.26.8, Docker Desktop 28.5.2)

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt / goimports | `gofmt -l .`, `goimports -l -local … .` | exit 0, tanpa output |
| vet | `go vet ./...` + `go vet -tags=integration ./...` | exit 0 |
| lint | `golangci-lint run ./...` dan `--build-tags=integration` (v1.64.8) | exit 0, 0 temuan (setelah memperbaiki 11 temuan errcheck/gosec di kode baru) |
| build | `make build` | exit 0 |
| unit + race | `make test` | exit 0; `order` 65.2%, `order/payment` 88.2%, `config` 83.8% |
| integration + race | `go test -race -tags=integration -count=1 -cover ./...` | Run #1: **FAIL** di `reservation` & `reservation/stock` saat `TestMain` menyalakan container (`lookup localhost: i/o timeout`) — bukan assertion; kedua paket lulus saat dijalankan sendiri. Run #2 (tanpa perubahan): **15 paket ok, exit 0**; `order` 83.7% |
| race berulang | `-count=5 -run 'Parallel\|Race\|Concurrent\|Expiry\|SameKey\|GatewayDown' ./internal/order/` | exit 0, tanpa `DATA RACE` |
| mutation test | panggil gateway di dalam transaksi (sementara) | unit **dan** integration gagal sesuai harapan; kode dikembalikan |
| sqlc sync | `sqlc generate` | kode generated sinkron dengan query |
| migrasi | `TestIntegrationMigrationsRollBackAndReapply` | 4→3 order tetap ada, 3→4 backfill `pay_before`, 4→0→4 bersih |
| skip | `grep -c SKIP` di log | 0 test di-skip |

### Keputusan & konflik

Lihat bagian *Conflicts and decisions* di matrix (C1–C5). Ringkas: Linear menang atas dokumen lama (410, `sold` tidak
disentuh saat checkout); client payment dibuat di RIZ-22 karena urutan dependensi; kegagalan gateway setelah commit →
`502` + resume dengan key yang sama.

### Keterbatasan

- Belum ada payment gateway sungguhan di dev: `PAYMENT_BASE_URL` menunjuk simulator yang dibuat di RIZ-23. Sampai itu,
  checkout di `make run` akan membalas `502` (order tetap tersimpan dan kedaluwarsa normal).
- `PAYMENT_CALLBACK_URL` menunjuk `POST /v1/webhooks/payment` yang baru dibuat di RIZ-24.
- VM WSL hanya 3 GiB RAM; menjalankan seluruh paket integration paralel bisa membuat start container time out
  (terjadi 1 dari 2 run). Bukan regresi kode; opsi mitigasi: `go test -p 4 …`.

### Next dependency

RIZ-23 (W3-03 Payment gateway simulator) — diblokir RIZ-22; mulai setelah PR RIZ-22 di-merge dengan approval owner.
