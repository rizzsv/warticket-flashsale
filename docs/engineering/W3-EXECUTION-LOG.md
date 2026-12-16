# W3 Execution Log — Checkout Idempotent & Pembayaran

Catatan eksekusi milestone W3 (`RIZ-21` … `RIZ-26`). Diperbarui setiap issue selesai.

## Status milestone

| Issue | Judul | Status |
|---|---|---|
| RIZ-21 | W3-01 Middleware Idempotency-Key | ✅ Done (Linear Done, diverifikasi ulang 2026-12-16) |
| RIZ-22 | W3-02 Transactional Checkout API | ✅ Done (PR #17, merge `bd21bac`, owner approval eksplisit) |
| RIZ-23 | W3-03 Payment Gateway Simulator | ✅ Done (PR #18, merge `036016c`, squash-merge otomatis setelah semua gate lulus) |
| RIZ-24 | W3-04 Payment Webhook | ✅ Done (PR #19, merge `942778e`, squash-merge otomatis setelah semua gate lulus) |
| RIZ-25 | W3-05 Stock Reconciliation | ✅ Done (PR #20, merge `d79592c`, squash-merge otomatis setelah semua gate lulus) |
| RIZ-26 | W3-06 E2E Test Suite | ✅ Done (PR #21, merge `8e8fea2`, squash-merge otomatis setelah semua gate lulus) |

**W3 selesai (2026-12-16).** Keenam issue Done di Linear, masing-masing dengan PR yang di-merge. Di `main` `8e8fea2`
setelah merge terakhir: `make build` ok, `make test` 18 paket ok, `make test-e2e` ok (36 s). Tujuan milestone
("double submit dan webhook dobel tetap menghasilkan satu order PAID") dibuktikan oleh
`TestCheckout_DoubleSubmit_SameKey_CreatesOneOrder` dan `TestWebhook_Duplicate_MarksPaidOnce`. W4 belum dimulai.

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

### Audit owner: Idempotency-Key vs. kegagalan payment gateway (PR #17 ditahan, 2026-12-16)

**Hipotesis yang diaudit:** respons `502` setelah commit disimpan sebagai `COMPLETED`. Akibatnya retry dengan key `K1`
hanya mendapat replay `502` dan tidak pernah sampai ke handler checkout.

**Hasil: hipotesis tidak terbukti.** Tidak ada perubahan kode produksi.

- `internal/platform/idempotency/middleware.go` `execute`: `status >= 500 || overflow` → `release`; selain itu → `complete`.
  Panic atau abort → `release` lewat `defer`. `5xx` tidak pernah disimpan.
- `ReleaseKey` (`queries/idempotency.sql`): `DELETE … WHERE lock_token = $token AND status = 'IN_PROGRESS'`. Hanya pemilik
  lock yang bisa melepas key, dan key yang sudah `COMPLETED` tidak bisa dihapus.
- `CompleteKey`: `UPDATE … WHERE lock_token = $token AND status = 'IN_PROGRESS'`. Request zombie dengan token lama tidak
  bisa menimpa hasil.
- `ReclaimKey`: mengambil alih key `IN_PROGRESS` yang basi (lebih lama dari `IDEMPOTENCY_LOCK_TIMEOUT`, payload sama), atau key
  yang lewat TTL. Ini memulihkan crash setelah commit.
- `internal/order/checkout.go` `resumableOrder`: dengan key sama + user sama + order `PENDING_PAYMENT` + `pay_before > now`,
  order yang sudah ada dilanjutkan dan tidak ada insert baru. `orders.reservation_id UNIQUE` tetap jadi pertahanan terakhir.

**Bukti reproduksi** (`internal/order/checkout_retry_integration_test.go`, PostgreSQL + Redis asli, stack HTTP lengkap):

| Skenario | Test | Hasil |
|---|---|---|
| K1 → commit → gateway 503 → API 502 → retry K1 | `TestIntegrationAudit502IsNotStoredAndSameKeyRetryResumesSameOrder` | Tidak ada baris idempotency setelah 502. Retry dieksekusi (bukan replay) → 201 dengan `order_id` yang sama, 1 order, 1 item. Panggilan ketiga me-replay 201 byte-identik tanpa panggilan gateway. |
| 10 retry K1 paralel setelah 502 | `TestIntegrationAuditConcurrentSameKeyRetriesAfter502` | 1 eksekusi, 9× `409 IDEMPOTENCY_IN_PROGRESS`, 1 panggilan gateway, 1 order |
| Proses crash setelah commit (tanpa `payment_ref` / setelah `payment_ref` tersimpan) | `TestIntegrationAuditCrashAfterCommitRecoversWithSameKey` (2 subtest) | Sebelum lock timeout: 409. Sesudahnya retry K1 mengambil alih dan membalas 201 dengan order yang sama. Zombie tidak bisa menimpa `COMPLETED`. |
| Gateway timeout, hasil tak diketahui (intent dibuat, client menyerah) | `TestIntegrationAuditGatewayTimeoutWithUnknownOutcomeConverges` | 502 tidak disimpan. Retry mendapat `payment_ref` yang sama. 1 intent. Kedua panggilan membawa `Idempotency-Key = order_id`. |

**Test sebelum/sesudah:** keempat test baru langsung **PASS** pada kode PR #17 yang tidak diubah (commit `44973a8`).
Untuk membuktikan test-nya bisa gagal, middleware dimutasi sementara (`5xx` disimpan sebagai `COMPLETED`). Hasilnya 4 test
gagal, yaitu 3 test audit + `TestIntegrationCheckoutGatewayDownThenSameKeyResumes` (pesan: `502 must not be stored: found
idempotency row status=COMPLETED`, `resume status = 502`). Mutasi dikembalikan dan `git diff` middleware kosong.

**Catatan terbuka C6:** konvergensi pada timeout bergantung pada gateway yang men-dedup berdasarkan `Idempotency-Key`.
Kriteria Linear RIZ-23 tidak mensyaratkannya, jadi ini dicatat sebagai keputusan owner, bukan perubahan scope.

**Gate setelah audit:** gofmt/goimports bersih · `go vet` (default + integration) exit 0 · `make lint` exit 0 · lint
`--build-tags=integration` exit 0 · `make test` exit 0 (14 paket ok) · `go test -race -tags=integration -count=1 -p 4 ./...`
exit 0 (15/15 paket ok) · `-race -count=5` pada test audit + konkurensi checkout exit 0, tanpa `DATA RACE` · suite RIZ-21
(`internal/platform/idempotency`, integration + race) ok, 34 test/subtest PASS · 0 FAIL/SKIP di paket `order` dan
`idempotency`.

### Merge RIZ-22 (2026-12-16)

PR #17 di-squash-merge setelah approval eksplisit owner dengan `--match-head-commit 797c53d`. Merge commit `bd21bac`
(parent `500aca3`) punya tree yang identik byte-per-byte dengan head yang diaudit. `main` lokal = `origin/main`; branch
RIZ-22 dihapus. Linear RIZ-22 → Done. Owner memutuskan C6 = opsi 1 (simulator wajib menghormati `Idempotency-Key`).

---

## Audit sisa W3 (2026-12-16, sebelum RIZ-23)

Owner memberi wewenang eksekusi otonom untuk RIZ-23..26, termasuk squash-merge setelah semua gate lulus. Seluruh W3
dibaca ulang langsung di Linear dan repository. Tabel dependensi dan konflik baru C7–C9 ada di
`W3-REQUIREMENTS-MATRIX.md`. Baseline terverifikasi:
- `main` = `origin/main` = `bd21bac`, working tree bersih, tanpa stash, tanpa branch atau PR lain.
- Distro Ubuntu (home, `GOCACHE`, `GOMODCACHE`) di `D:\WSL\Ubuntu`, data Docker di `E:\docker\wsl`, `/tmp` tmpfs.

---

## RIZ-23 — W3-03 Payment gateway simulator

- **Linear:** In Progress (2026-12-16)
- **Branch:** `rizqsyafriano/riz-23-w3-03-payment-gateway-simulator` (dari `main` `bd21bac`)
- **Migrasi:** tidak ada

### File

| File | Keterangan |
|---|---|
| `internal/platform/webhooksig/` | `Signer.Sign` / `Signer.Verify`: HMAC-SHA256 atas `timestamp + "." + raw body`, `hmac.Equal`, toleransi ±5 menit, timestamp kanonik, secret ≥ 32 byte. Dipakai ulang RIZ-24. |
| `internal/paysim/intents.go` | `IntentStore` di memori (map + mutex): C6, satu `Idempotency-Key` → satu intent; payload beda → `ErrKeyReused`; settle sekali |
| `internal/paysim/webhook.go` | `Dispatcher`: delay, kirim ber-tanda-tangan, retry non-2xx sampai `WEBHOOK_MAX_ATTEMPTS` dengan backoff eksponensial (cap 30 s), tanda tangan ulang per percobaan, `http.Client` sendiri tanpa redirect, shutdown graceful |
| `internal/paysim/server.go` | `POST /intents`, `POST /intents/{ref}/pay?result=`, `GET /healthz`; chaos `AUTO_PAY`, `FAIL_RATE`, `DUPLICATE_RATE`, `DELAY_MAX`; random dari `crypto/rand` (diinjeksi di test) |
| `internal/paysim/config.go` | Env + validasi (rate di [0,1], secret tidak pernah ditampilkan) |
| `cmd/paysim/main.go` | Entrypoint + `-healthcheck` (image distroless tanpa shell) |
| `deploy/paysim.Dockerfile`, `.dockerignore`, `deploy/docker-compose.dev.yml` | Service `paysim` terpisah, non-root, health check, `host.docker.internal` ke API di host |
| `Makefile`, `.env.example`, `README.md` | `run-paysim`, `build` ikut `paysim`, env simulator, bagian *Payment Gateway Simulator* |

### Hasil verifikasi

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt / goimports | `gofmt -l .`, `goimports -l -local … .` | tanpa output |
| vet | `go vet ./...` + `-tags=integration` | exit 0 |
| lint | `make lint` + `--build-tags=integration` | exit 0. Temuan awal `bodyclose` (helper test mengembalikan `*http.Response` yang body-nya sudah ditutup) dan gosec G101 (nama konstanta fixture) diperbaiki di kode, tanpa `nolint`. |
| build | `make build` | exit 0 (`api`, `worker`, `paysim`) |
| sqlc | `sqlc generate` | tidak ada diff |
| unit + race | `make test` | exit 0; 16 paket ok, 0 FAIL; `paysim` 95.4 %, `webhooksig` 100 % |
| flakiness | `go test -race -count=10 ./internal/paysim/ ./internal/platform/webhooksig/` | exit 0 |
| integration + race | `go test -race -tags=integration -count=1 -p 4 ./...` | exit 0; 17 paket ok, 0 FAIL; tanpa `DATA RACE` |
| Docker Compose | `docker compose … up -d --build --wait paysim` | container `healthy`; image 17.3 MB |
| alur nyata di container | intent → replay key sama → pay → webhook ke receiver Python di host | HMAC diverifikasi independen dengan Python `hmac` → `signature_valid: true`. Replay → `200` + `Idempotent-Replayed: true` + `payment_ref` sama. Retry nyata terlihat: percobaan 1 timeout lewat bridge host, percobaan 2 diterima `200`. |

Container uji dihapus setelah verifikasi (`compose rm -sf paysim`). Container dev `warticket-postgres` dan
`warticket-redis` tidak disentuh. Image `golang:1.26.8-alpine` (build stage) tersimpan di data Docker E:.

### Keputusan

- **C6:** key sama + payload sama → intent sama (`200` + `Idempotent-Replayed`); payload beda → `422`
  `IDEMPOTENCY_KEY_REUSED` (sama dengan kontrak RIZ-21); tanpa key → tanpa dedup (header opsional, dokumentasi di README).
- `paid_at` = `null` untuk `FAILED` (field tetap ada sesuai daftar payload Linear).
- Duplikat memakai byte body yang sama dan delay acak sendiri, sehingga bisa datang sebelum, sesudah, atau bersamaan.

### Keterbatasan

- Intent di memori hilang saat simulator restart (sesuai langkah 1 Linear; simulator bukan sistem pembayaran).
- Webhook tertunda dibatalkan bila shutdown melewati `SHUTDOWN_TIMEOUT` (dicatat di log `WARN`).
- `PAYMENT_CALLBACK_URL` di `.env.example` diubah ke `host.docker.internal` agar simulator di container bisa mencapai API
  di host. Default kode tetap `localhost` untuk `make run-paysim`.

### Next dependency

RIZ-24 (webhook `POST /v1/webhooks/payment`) memakai `webhooksig.Signer.Verify` dan payload `Event` ini.

## RIZ-24 — W3-04 Webhook pembayaran: verifikasi HMAC & update order idempotent

- **Linear:** In Progress (2026-12-16); RIZ-23 Done dan merged (`036016c`) sebelum mulai
- **Branch:** `rizqsyafriano/riz-24-w3-04-webhook-pembayaran-verifikasi` (dari `main` `036016c`)
- **Migrasi:** `000005_payment_webhooks` (baru; migrasi lama tidak diubah)

### File

| File | Keterangan |
|---|---|
| `migrations/000005_payment_webhooks.{up,down}.sql` | Status `PAID_AFTER_EXPIRY`, `orders.paid_at`, tabel `processed_webhooks` (PK `event_id`, `outcome` ber-CHECK, tanpa FK ke order). Down memulihkan constraint lebih dulu sehingga menolak rollback tanpa efek selama ada order `PAID_AFTER_EXPIRY`. |
| `internal/order/queries/orders.sql` + `internal/*/db` (sqlc) | Query dedup, lock order `FOR UPDATE OF o` (by ref / by id), transisi ber-guard status, attach ref, `sold + qty <= quota`. Kolom `paid_at` ikut di query order lama; model sqlc paket lain ikut ter-regenerate (`PaidAt`, `ProcessedWebhook`). |
| `internal/order/webhook.go` | `PaymentWebhookService` (tabel transisi, dedup, rilis stok setelah commit) + `PaymentRepository` PostgreSQL |
| `internal/order/webhook_handler.go` | `POST /v1/webhooks/payment`: raw body ≤ 64 KiB, `webhooksig.Verify`, `401`/`400`/`413`/`500`, `200 processed|duplicate` |
| `internal/order/checkout.go` | C5: `SetPaymentRef` → `ErrNotPending` dengan `payment_ref` sama di order → kembalikan order itu, bukan `409` |
| `internal/order/repository.go` | `Order.PaidAt` |
| `internal/platform/config/config.go`, `cmd/api/main.go` | `PAYMENT_WEBHOOK_SECRET` (dicek sebelum koneksi apa pun; API gagal start bila < 32 byte), route webhook tanpa JWT/idempotency |
| Test | `webhook_test.go`, `webhook_handler_test.go`, `checkout_test.go` (unit); `webhook_integration_test.go`, `checkout_integration_test.go` (env + hook `onIntent`), `internal/integration/migrations_integration_test.go` (000005) |
| Docs | `docs/design/reservation-flow.md` §2–§4, `docs/database-schema.md` §9, `docs/api-examples.http`, `README.md`, matrix W3 |

### Hasil verifikasi

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt / goimports | `gofmt -l cmd internal`, `goimports -l -local … cmd internal` | tanpa output |
| vet | `go vet ./...` + `-tags=integration` | exit 0 |
| lint | `make lint` + `golangci-lint run --build-tags=integration ./...` | exit 0. Temuan gosec G115 (konversi `int → int32` di helper test) diperbaiki dengan scan langsung ke `int32`, tanpa `nolint`. |
| build | `make build` | exit 0 |
| sqlc | checksum `internal/*/db/*.go` sebelum/sesudah `sqlc generate` | sama |
| unit + race | `make test` | exit 0; 17 paket ok, 0 FAIL; `internal/order` 68.5 % (logika webhook & handler 100 %; adapter PostgreSQL dicakup integration test, sama seperti `repository.go`) |
| flakiness | `go test -race -count=20 -run 'Webhook\|Payment\|Checkout\|Signature' ./internal/order/`; integration `-count=5 -run 'Webhook\|SweeperSkips'` | exit 0 keduanya |
| integration + race | `go test -race -tags=integration -count=1 -p 4 ./...` | exit 0; 18 paket ok, 0 FAIL; tanpa `DATA RACE` |
| migrasi | `TestIntegrationMigrationsRollBackAndReapply` | 5→4 ditolak saat ada `PAID_AFTER_EXPIRY` (skema utuh), lalu 5→4→5 dan 0↔latest |
| fail-fast secret | binary API tanpa / dengan secret pendek | `startup error: PAYMENT_WEBHOOK_SECRET: webhook secret must be at least 32 bytes`, exit 1, sebelum koneksi DB; nilai secret tidak tercetak |

Test race webhook vs sweeper (20 ronde) menunjukkan kedua urutan terjadi (mis. `paid first 1, expiry first 19`);
urutan "webhook mengunci duluan" juga dibuktikan deterministik oleh `TestIntegrationSweeperSkipsOrderLockedByWebhook`.

### Keputusan

- **C4, C5** diselesaikan (lihat matrix). **C10** dicatat: kasus di luar langkah 4 Linear (`PAID` untuk order `FAILED`,
  `PAID` melebihi kuota, payload tidak cocok, order tidak dikenal) tidak membuat state order baru; hasilnya dicatat di
  `processed_webhooks.outcome` (`REFUND_REQUIRED`, `MISMATCH`, `UNKNOWN_ORDER`, `IGNORED`) dan tidak pernah menjual
  atau melepas stok.
- "Expired" berarti status `EXPIRED` (stok sudah kembali), bukan sekadar `pay_before` lewat.
- Semua hasil yang ter-commit dijawab `200` agar gateway berhenti retry; hanya error database yang `500`.

### Keterbatasan

- Belum ada uji live API + `paysim` di container dalam PR ini: alur HTTP penuh diuji lewat `httptest` dengan PostgreSQL
  dan Redis asli. Uji end-to-end API ↔ simulator adalah scope RIZ-26.
- Bila Redis gagal setelah `FAILED` di-commit, stok baru pulih lewat rekonsiliasi (RIZ-25); kejadian itu di-log `ERROR`.
- Pembayaran `PAID_AFTER_EXPIRY` / `REFUND_REQUIRED` hanya dicatat (log + `processed_webhooks`); proses refund di luar W3.

### Next dependency

RIZ-25 (rekonsiliasi) memakai invariant `sold + Redis + HELD + PENDING_PAYMENT = quota` yang kini dijaga webhook.

## RIZ-25 — W3-05 Rekonsiliasi stok Redis vs Postgres

- **Linear:** In Progress (2026-12-16); RIZ-24 Done dan merged (`942778e`) sebelum mulai
- **Branch:** `rizqsyafriano/riz-25-w3-05-rekonsiliasi-stok-redis-vs` (dari `main` `942778e`)
- **Migrasi:** `000006_stock_discrepancies` (baru)

### File

| File | Keterangan |
|---|---|
| `migrations/000006_stock_discrepancies.{up,down}.sql` | Log audit selisih: expected, actual (`NULL` = key hilang), applied, rincian quota/sold/held/pending, `action` dan `source` ber-CHECK |
| `internal/reconcile/` (+ `queries`, `db` via sqlc, entri baru di `sqlc.yaml`) | `ComputeExpectedStock` (satu statement), `Reconcile` (advisory lock per kategori, dua sampel, warm-up `SET NX`, lapor, perbaikan relatif, cek "sepi" untuk menaikkan), `ReconcileAll`, `Run` (startup + interval), handler admin |
| `internal/reservation/stock/scripts/adjust.lua`, `store.go` | `Adjust` (delta, clamp `[0, quota]`); `WarmUpAll`/`CategorySeed` dihapus (rumus `quota − sold`, satu pemakai, tanpa test) |
| `internal/reservation/lock.go` | `RedisLocker.ReservationsInFlight` (SCAN `lock:resv:*:{event}`) |
| `internal/reservation/service.go` | `WithExpectedStock` (opsi variadik; signature lama tetap) untuk lazy warm-up (C8) |
| `internal/platform/config/config.go` | `RECONCILE_INTERVAL` (default `1m`, harus positif) |
| `cmd/api/main.go`, `cmd/worker/main.go` | Startup API: `ReconcileAll(report)` menggantikan `WarmUpAll`; route admin; worker menjalankan `Run` mode lapor |
| `internal/testutil/containers.go` | `TruncateAll` ikut mengosongkan `stock_discrepancies` dan `processed_webhooks` |
| Test | `internal/reconcile/*_test.go` (unit), `internal/integration/reconcile_integration_test.go`, `migrations_integration_test.go` (000006), `store_integration_test.go` (`Adjust`), `concurrency_test.go` (lazy warm-up), `config_test.go` |
| Docs | ADR-002 §7 *Kalau Redis mati*, `reservation-flow.md` #5/#19/#20, `database-schema.md` §10, `api-examples.http`, README, `.env.example`, matrix |

### Hasil verifikasi

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt / goimports | `gofmt -l cmd internal`, `goimports -l -local … cmd internal` | tanpa output (setelah `gofmt -w` pada satu test) |
| vet | `go vet ./...` + `-tags=integration` | exit 0 |
| lint | `make lint` + `--build-tags=integration` | exit 0. Temuan awal errcheck (error `GetRemaining` diabaikan di test) dan gosec G115 (`int → int32` di test) diperbaiki di kode, tanpa `nolint`. |
| build | `make build` | exit 0 |
| sqlc | checksum `internal/*/db/*.go` sebelum/sesudah `sqlc generate` | sama |
| unit + race | `make test` | exit 0; 18 paket ok, 0 FAIL; `internal/reconcile` 82.8 % (logika & handler hampir penuh; adapter PostgreSQL dicakup integration) |
| integration + race | `go test -race -tags=integration -count=1 -p 4 ./...` | exit 0; 19 paket ok, 0 FAIL; tanpa `DATA RACE` |
| flakiness | unit `internal/reconcile` `-count=20`; integration `Reconcile\|LazyWarmUp\|Migrations` `-count=5`; `Adjust` `-count=5` | exit 0 semuanya |
| mutation | cek "sepi" diganti `return true` | `TestIntegrationReconcileFixAlongsideReservationsDoesNotOverAllocate` gagal 3/3 (45 unit ditahan untuk kuota 40); dikembalikan, diverifikasi tidak ada sisa |

### Keputusan

- **C7, C8** diselesaikan; **C9** diperluas dengan kasus cerminnya (pelepasan yang commit sebelum warm-up menghitung
  `expected`, tetapi langkah Redis-nya jalan setelahnya), keduanya di ADR-002 §7.
- **C11** baru: perbaikan menurunkan langsung, menaikkan hanya saat kategori sepi (`DEFERRED` bila tidak). Ditemukan
  saat menguji: dua sampel berturut-turut bisa sama-sama menunjukkan defisit palsu dari pekerjaan berjalan (4–11 kali
  per run uji).
- Job worker tetap mode lapor (Linear langkah 4: default lapor). Warm-up key hilang tetap dilakukan di mode lapor
  (langkah 3).

### Keterbatasan

- Risiko sisa C9 (milidetik di sekitar kehilangan data Redis) tidak bisa dihapus tanpa mengubah jalur reservasi;
  penjaga terakhirnya guard kuota RIZ-24, dibuktikan `TestIntegrationReconcileRedisFlushDuringTrafficNeverOversells`.
- `ReservationsInFlight` memakai `SCAN` (hanya di jalur admin yang menaikkan counter).
- Belum ada metrik Prometheus; selisih tersedia lewat log terstruktur dan `stock_discrepancies` (dashboard di W5-03).

### Next dependency

RIZ-26 (e2e) memakai invariant yang sama (`sold + Redis + HELD + PENDING_PAYMENT = quota`) di akhir setiap skenario.

## RIZ-26 — W3-06 Test e2e checkout: double submit, webhook dobel & telat

- **Linear:** Done (2026-12-16, PR #21, merge `8e8fea2`); RIZ-25 Done dan merged (`d79592c`) sebelum mulai. Status
  tidak sempat dipindah ke In Progress sebelum Done, jadi Linear tidak punya waktu mulai untuk issue ini.
- **Branch:** `rizqsyafriano/riz-26-w3-06-test-e2e-checkout-double-submit` (dari `main` `d79592c`)
- **Migrasi:** tidak ada

### File

| File | Keterangan |
|---|---|
| `internal/app/app.go` | `NewAPI` dan `RunWorker`: perakitan yang sebelumnya ada di `cmd/api/main.go` dan `cmd/worker/main.go`, dipindah apa adanya agar suite e2e menjalankan wiring yang sama dengan produksi |
| `cmd/api/main.go`, `cmd/worker/main.go` | Hanya config, logger, koneksi, signal, lalu memanggil `internal/app`. Urutan fail-fast `PAYMENT_WEBHOOK_SECRET` sebelum koneksi tetap (dicek dengan binary: exit 1, secret tidak dicetak) |
| `internal/testutil/{containers,doc}.go` | Build tag `integration \|\| e2e` (dipakai ulang, tidak diduplikasi) |
| `test/e2e/harness_e2e_test.go` | Sistem per test: reset container, paysim `httptest` + dispatcher, API `httptest` (URL diketahui sebelum start untuk `PAYMENT_CALLBACK_URL`), worker; perekam balasan webhook; helper HTTP; `eventually` (polling, bukan sleep); cleanup = kirim semua webhook tertunda, hentikan worker, cek invariant |
| `test/e2e/checkout_e2e_test.go` | 9 skenario (lihat matrix RIZ-26) |
| `Makefile` | `make test-e2e` |
| Docs | `reservation-flow.md` §4 (tautan test e2e), README (struktur, perintah, bagian suite e2e), matrix (RIZ-25 ✅, RIZ-26, C12) |

### Hasil verifikasi

| Gate | Perintah | Hasil |
|---|---|---|
| gofmt / goimports | `gofmt -l cmd internal test`, `goimports -l -local … cmd internal test` | tanpa output |
| vet | `go vet ./...` dengan tanpa tag, `integration`, `e2e` | exit 0 ketiganya |
| lint | `make lint` + `--build-tags=integration` + `--build-tags=e2e` | exit 0. Temuan awal di tag `e2e` (errcheck `json.Unmarshal`, G101 secret test, G115) diperbaiki di kode: secret test acak per run, error ditangani, scan langsung ke `int32`; tanpa `nolint` |
| build | `make build` | exit 0 |
| sqlc | checksum sebelum/sesudah `sqlc generate` | sama |
| unit + race | `make test` | exit 0; 18 paket ok, 0 FAIL (`internal/app` 0 % unit: wiring murni, dicakup e2e) |
| integration + race | `go test -race -tags=integration -count=1 -p 4 ./...` | exit 0; 19 paket ok, 0 FAIL, 0 `DATA RACE` |
| e2e | `make test-e2e` | ok, 33–37 s test (39–46 s total dengan kompilasi) < 2 menit |
| flakiness | `go test -tags=e2e -count=3 ./test/e2e/` | 27/27 pass, 82 s |
| mutation | webhook `FAILED` tanpa `ReleaseOnce` | `TestFlashSale_…` gagal hanya karena cek invariant (`sold 4 + redis 0 + held 0 + pending 0 != quota 12`); dikembalikan, tanpa sisa |

### Keputusan

- **C12:** suite e2e tanpa `-race` (bcrypt cost 12: 5,1 s per hash dengan race, 0,37 s tanpa; dengan race suite
  350 s). Cost produksi tidak diubah, tidak ada jalan pintas auth khusus test.
- Batas waktu (hold 10 menit, bayar 15 menit) dimajukan di database (`expires_at`, `pay_before`) alih-alih menunggu;
  sweeper worker asli lalu memprosesnya. Role admin diberikan langsung di database seperti `cmd/seed` (tidak ada
  endpoint pemberian role).
- Setiap test memulai dari container kosong dan membuat event/kategori sendiri (jebakan "skenario saling ganggu").

### Keterbatasan

- Status order dibaca dari database karena belum ada endpoint `GET` order (bukan scope W3).
- Tidak ada test queue (W4-07) atau load test (W5-04) sesuai scope Out.

### Next dependency

RIZ-27 (W4-01) di milestone W4, tidak dimulai di eksekusi ini.
