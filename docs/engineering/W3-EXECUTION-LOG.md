# W3 Execution Log — Checkout Idempotent & Pembayaran

Catatan eksekusi milestone W3 (`RIZ-21` … `RIZ-26`). Diperbarui setiap issue selesai.

## Status milestone

| Issue | Judul | Status |
|---|---|---|
| RIZ-21 | W3-01 Middleware Idempotency-Key | ✅ Done |
| RIZ-22 | W3-02 Transactional Checkout API | ⬜ Belum mulai |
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
