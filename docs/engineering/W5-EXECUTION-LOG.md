# W5 Execution Log — Waiting Room, Rate Limit & Load Test

| Issue | Title | Status |
|---|---|---|
| RIZ-34 | W5-01 Waiting room virtual dengan token giliran | ✅ Done (PR #30, squash-merge) |
| RIZ-35 | W5-02 Rate limiting token bucket di Redis | ✅ Done (PR #31, squash-merge) |
| RIZ-36 | W5-03 Dashboard admin | ✅ Done (PR #32, squash-merge) |
| RIZ-37 | W5-04 Skrip load test k6 | ✅ Done (PR #33, squash-merge) |
| RIZ-38 | W5-05 Load test, tuning & hasil di README | ✅ Done (PR #34, squash-merge) |

## RIZ-34 — W5-01 Waiting room virtual dengan token giliran

- **Branch:** `rizqsyafriano/riz-34-w5-01-waiting-room-virtual-dengan-token` (dari `main` `7638849`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #30 (2026-12-17)
- **Audit awal:** 5 issue W5 berantai 34 → 35 → 36 → 37 → 38, tanpa komentar; satu-satunya dokumen project adalah aturan
  kerja. Interpretasi W1–W6 dicatat di matriks sebelum coding.
- **Kode:** `internal/waitingroom` (Lua `enter`/`admit`/`consume`, `Store`, `Service`, `Admitter`, `TokenSigner`,
  `RequireAdmission`, `EventGate`, handler), `reservation.WithAdmissionCheck` + `ErrQueueTokenRejected`, config
  `QUEUE_ADMIT_RATE`/`QUEUE_ADMIT_INTERVAL`/`QUEUE_ADMISSION_TTL`, wiring API + worker. Tanpa migrasi.
- **Dampak lintas milestone:** `POST /v1/reservations` kini mewajibkan `X-Queue-Token` (AC2). Harness e2e W3/W4
  memasukkan pembeli lewat antrean (`env.admit`); test level service tidak berubah.

### Temuan saat implementasi

- Skrip admission pertama tidak pernah meloloskan siapa pun: saat jam admission belum ada, skrip keluar sebelum
  menyimpannya, sehingga jatah selalu dihitung dari "sekarang". Ketahuan oleh test 1.000 user (0 lolos dalam 15 s);
  diperbaiki dengan menyimpan jam pada run pertama.
- Test integrasi berbagi satu Redis: flag dan antrean test sebelumnya terbaca admission job test berikutnya. Setiap
  test kini mengosongkan Redis container miliknya sendiri.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| W1: join kedua tanpa `NX` dan tanpa cek posisi | `TestIntegrationJoiningTwiceKeepsThePlace` (pindah ke posisi 5) |
| W2: laju admission ×2 | `TestIntegrationThousandUsers…` (81 lolos setelah 0,3 s, batas 80) |
| W3: `ZPOPMAX` (LIFO) | `TestIntegrationThousandUsers…` (yang join pertama lolos ke-1000) |
| W4: token user lain diterima | `TestIntegrationRequireAdmission` (201, handler tercapai) |
| W5: sekali pakai tidak ditegakkan | `TestIntegrationRequireAdmission` (pemakaian ulang 201) |
| W6: event token tidak dicek | `TestEventGate` |
| W7: admission mengabaikan sold-out | `TestIntegrationSoldOutStopsTheQueue` |
| W8: expiry token tidak dicek | `TestTokenRejections`, `TestIntegrationRequireAdmission` |
| W9: reservasi gagal membakar token | `TestIntegrationRequireAdmission` (retry 403) |

Semua file dikembalikan byte-identik (`cmp`), cadangan dihapus.

### Gates & verifikasi dev

- gofmt 0 file, `go mod tidy` bersih, vet + golangci-lint (tanpa tag, `integration`, `e2e`) bersih, `sqlc diff`
  bersih, `make build`, `make test` ok.
- `make test-integration`: 28 paket ok, 0 DATA RACE (85 s), termasuk `test/resilience`; `internal/waitingroom`
  82.8 % (setelah test handler), `internal/reservation` 82.0 %, `internal/platform/config` 89.7 %.
- `make test-e2e`: ok (34.9 s) — semua skenario W3/W4 lewat antrean, plus 3 skenario waiting room.
- Dev (`.env.example`, DB versi 10, tanpa migrasi): admin membuat event uji "Smoke W5-01" (kuota 5) dan satu user
  uji; reservasi tanpa token → 403 `QUEUE_TOKEN_REQUIRED`; join → `WAITING` posisi 1, `Retry-After: 1`; lolos
  1,6 s kemudian; reservasi dengan token → 201 `HELD`; pakai ulang → 403 `QUEUE_TOKEN_USED`; info antrean admin
  200, user 403. Data uji bersifat tambahan (reservasi kedaluwarsa sendiri oleh sweeper). Proses dihentikan SIGTERM
  per PID; 0 ERROR, 0 token (`eyJ`) dan 0 kredensial di log.

## RIZ-35 — W5-02 Rate limiting token bucket di Redis

- **Branch:** `rizqsyafriano/riz-35-w5-02-rate-limiting-token-bucket-di` (dari `main` `a2d9a97`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #31 (2026-12-17)
- **Kode:** `internal/ratelimit` (Lua token bucket, `Limiter`, `CallerKey`, `Middleware`), config `RATE_LIMIT_*`
  dan `TRUSTED_PROXIES`, router memakai `ClientIPFromXFF` hanya bila proxy dikonfigurasi, aturan dipasang di
  reservasi (sebelum klaim token admission), join antrean dan baca katalog. ADR-004. Tanpa migrasi.
- **Dampak lintas milestone:** `catalog.Handler.RegisterRoutes` menerima middleware baca (2 test disesuaikan); harness
  e2e menaikkan batas karena semua pembeli simulasi memakai 127.0.0.1 dan beberapa skenario sengaja mengulang
  reservasi; satu test e2e baru menjalankan aturan asli.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| R1: kapasitas +1 | `TestIntegrationBurstThenRefused`, `TestIntegrationRefillsAtTheRate` |
| R2: tanpa refill | `TestIntegrationRefillsAtTheRate` |
| R3: refill 2× lebih cepat | `TestIntegrationRefillsAtTheRate` |
| R4: bucket tanpa batas atas | `TestIntegrationRefillsAtTheRate` — awalnya **lolos**: setelah idle lama key sudah kedaluwarsa (`PEXPIRE`) sehingga ikut membatasi. Test diperbaiki: idle di antara "penuh" dan "kedaluwarsa" |
| R5: `ByIP` diabaikan | `TestCallerKey` |
| R6: fail-closed (503) | `TestMiddlewareFailsOpen` |
| R7: tanpa `Retry-After` | `TestIntegrationTwoInstancesShareTheLimit` |
| R8: `X-Forwarded-For` selalu dipercaya | `TestClientIPTrustsOnlyConfiguredProxies` |
| R9: reservasi tidak dibatasi | e2e `TestRateLimit_…` |
| R10: reservasi per IP, bukan per user | e2e `TestRateLimit_…` (user lain ikut 429) |

Semua file dikembalikan byte-identik (`cmp`).

### Gates & verifikasi dev

- gofmt 0 file (satu perataan struct dirapikan), `go mod tidy` bersih, vet + golangci-lint 3 tag set bersih, 0
  `nolint` baru, `sqlc diff` bersih, `make build`, `make test` ok.
- `make test-integration`: 29 paket ok, 0 DATA RACE (110 s); `internal/ratelimit` 95.3 %, `httpserver` 80.6 %.
- `make test-e2e`: ok (39.7 s).
- Dev (`.env.example`, aturan default): user uji mengirim 6 reservasi tanpa token → 5× 403 `QUEUE_TOKEN_REQUIRED`
  dengan `RateLimit-Remaining` 4→0, ke-6 → 429 `RATE_LIMITED`, `Retry-After: 12`. Proses dihentikan per PID;
  0 ERROR, 0 token, 0 kredensial di log.

## RIZ-36 — W5-03 Dashboard admin

- **Branch:** `rizqsyafriano/riz-36-w5-03-dashboard-admin-stok-antrean` (dari `main` `d454839`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #32 (2026-12-17)
- **Kode:** `internal/dashboard` (stats service + cache Redis 1 s, handler, halaman `/admin` embed: HTML template,
  JS, CSS, favicon), query sqlc `internal/dashboard/queries/stats.sql` (tanpa migrasi; semua lewat index yang ada),
  `mq.Client.QueueDepths`, wiring di `app.NewAPI`.
- **Temuan:** status order `PAID_AFTER_EXPIRY` (migrasi 000005) hampir terlewat dari daftar status; ditambahkan dan
  diuji.
- **Temuan lingkungan dev (bukan bug W5):** paysim di container mengirim webhook ke
  `host.docker.internal:8082` (host Windows), sedangkan API yang dijalankan di WSL tidak bisa dijangkau dari situ;
  27 order demo pertama tertahan `PENDING_PAYMENT` dan akan kedaluwarsa oleh sweeper worker (stok kembali). Demo
  berikutnya memakai binary `bin/paysim` lokal di port 8091. Untuk load test (RIZ-37), API dan paysim harus berada
  di jaringan yang sama.
- **Demo dev:** API dengan `TRUSTED_PROXIES=127.0.0.1/32,::1/128` supaya skrip demo bisa mewakili 80 klien
  berbeda lewat `X-Forwarded-For` (aturan rate limit tidak dilonggarkan). Data tambahan di DB dev: 4 event
  "Demo Dashboard W5-03", ±320 user `demo36-*@dev.test`, reservasi/order demo. Tidak ada data dihapus.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| D1: stats tanpa cek role admin | `TestIntegrationStatsFromSeededData` (user → bukan 403) |
| D2: tanpa cache | `TestIntegrationStatsCachedForOneSecondThenMove` |
| D3: cache tanpa TTL | `TestIntegrationStatsCachedForOneSecondThenMove` (PTTL −1) |
| D4: HELD menghitung semua reservasi | `TestIntegrationStatsFromSeededData` |
| D5: selisih "terakhir" = yang tertua | `TestIntegrationStatsFromSeededData` |
| D6: status `PAID_AFTER_EXPIRY` tidak selalu dilaporkan | `TestIntegrationStatsFromSeededData` — awalnya **lolos** (data seed punya order di semua status); ditambah event tanpa order yang wajib melaporkan 5 status bernilai 0 |
| D7: broker error menggagalkan stats | `TestIntegrationStatsFromSeededData` |
| D8: query string dipantulkan ke halaman | `TestPageIsAShellWithStrictHeaders` |
| D9: header CSP hilang | `TestPageIsAShellWithStrictHeaders` |
| D10: JS merender HTML (`innerHTML`) | `TestAssetsAndTheStatsRouteIsProtected` |

Mutasi SQL diterapkan ke kode hasil sqlc (`db/stats.sql.go`), karena file `.sql` tidak dibaca saat runtime. Semua file
dikembalikan byte-identik (`cmp`).

### Gates & verifikasi dev

- gofmt/goimports 0 file, `go mod tidy` bersih, vet + golangci-lint 3 tag set bersih, 0 `nolint` baru, `sqlc diff`
  bersih, `make build`, `make test` ok, `make test-e2e` ok (44.5 s).
- `make test-integration`: run pertama **gagal** di dua test W4 yang tidak disentuh branch ini —
  `TestIntegrationRelayPublishesWithinOneSecondOfCommit` (outbox) dan
  `TestIntegrationHundredPaidOrdersThroughThePipelineMatchTheOrders` (report, timeout 60 s). Container RabbitMQ
  butuh ±45 s untuk start (VM 4 GB, semua paket menyalakan container paralel; paket `dashboard` menambah satu stack
  Postgres+Redis). Dua paket itu lalu lulus 2/2 saat dijalankan sendiri; dua run penuh tanpa cache
  (`GOFLAGS=-count=1`) berikutnya lulus 30/30 paket, 0 race (196 s dan sekali lagi). Dicatat sebagai sensitivitas
  waktu test W4 terhadap kontensi container, bukan regresi; tidak ada test yang diubah atau di-skip.
- Coverage: `internal/dashboard` 86.0 %, `internal/platform/mq` 87.3 %.
- Dev: dashboard dibuka di Chromium headless (Playwright dari cache lokal pengguna, tanpa instalasi global), login
  admin, polling 2 s; nilai di tiga polling berurutan: stok 27 → 20 → 14, terjual 18 → 25 → 27, HELD 38 → 38 → 43,
  antre 38 → 33 → 28; 0 error di console. API/worker/paysim lokal dihentikan per PID; 0 ERROR, 0 token, 0
  kredensial/secret di log.

## RIZ-37 — W5-04 Skrip load test k6

- **Branch:** `rizqsyafriano/riz-37-w5-04-skrip-load-test-k6-5000-user` (dari `main` `44ef269`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #33 (2026-12-17)
- **Kode:** `cmd/loadtest` (`migrate`, `seed`, `verify`; menolak DB selain `warticket_loadtest` di loopback),
  `loadtest/war.js`, `loadtest/docker-compose.yml` (project `warticket-loadtest`, Postgres di tmpfs),
  `loadtest/loadtest.env`, `loadtest/stack.sh`, target Makefile `loadtest-*`, `.gitignore` (`loadtest/.bin`,
  `.run`, `data`). Tidak ada perubahan pada kode aplikasi atau migrasi.
- **k6:** v2.4.0, binary disalin dari `grafana/k6@sha256:d41bb79c…` ke `loadtest/.bin/` (tanpa instalasi global).
- **Keputusan:** W17–W24 di matrix.

### Run

Semua di laptop yang sama (Ryzen 7 7735HS, WSL2 6 CPU / 4 GB, swap 2 GB), stack dev tetap menyala.

| Run | Pembeli / tiket | Hasil | Verify |
|---|---|---|---|
| `smoke-100` | 100 / 1.000 | 100 reservasi + checkout, 0 % unexpected | ❌ (memang: 100 dari 1.000), exit 1 |
| `dev-500` | 500 / 100 | 100 + 100, 400 sold out, 0 % unexpected, p95 reserve 186 ms; k6 puncak 204 MiB | ✅ 9/9 |
| `war-5000-a` | 5.000 / 1.000 | 1.000 + 1.000, 4.000 sold out, 35.214 request / 64,6 s, 0 % unexpected; p95 reserve **5.148 ms** (threshold 300 ms gagal, k6 exit 99); k6 puncak 1,45 GiB; ±190 MiB swap-out | ✅ 9/9, tepat 1.000 |
| `experiment-no-lua` | 5.000 / 1.000 | 1.604 reservasi + checkout untuk 1.000 tiket | ❌ oversell, exit 1 |

Log API/worker/paysim `war-5000-a`: 0 ERROR, 0 WARN. Log `experiment-no-lua`: 604 ERROR "payment received but
category quota is exhausted; refund required" (satu per pembayaran kelebihan), 0 lainnya.

### Temuan

- **Oversell tanpa Lua** (branch `experiment/riz-37-no-lua-oversell`, di-push, tidak di-merge): GET lalu SET membuat
  Redis memberi 1.604 hold untuk 1.000 tiket. `CHECK (sold <= quota)` di PostgreSQL menahan tiket di 1.000, tapi
  604 pembeli sudah membayar tanpa tiket. Script Lua atomik yang mencegahnya sejak awal.
- **Latensi `war-5000-a` tidak lulus target** dan sebagian mengukur keterbatasan mesin: k6 butuh ±0,3 MiB/VU dan
  VM 4 GB sudah swap. `.wslconfig` adalah konfigurasi global dan tidak diubah tanpa persetujuan. Analisis (pprof) dan
  perbaikan terukur: RIZ-38.
- **Join p95 4,6 s:** 5.000 join dalam detik pertama (simulasi jam buka) — bahan analisis RIZ-38.

### Mutation test (`cmd/loadtest/verify.go`)

| Mutasi | Test yang gagal |
|---|---|
| V1: `paid >= expected` (oversell lolos) | `TestEvaluate` (oversell) |
| V2: `sold > quota` tidak dicek | awalnya **lolos** (kasus oversell juga menaikkan `paid`); ditambah kasus "sold column over quota" → `TestEvaluate` |
| V3: hold/pending tidak dihitung dalam oversell | `TestEvaluate` (oversell) |
| V4: key stok Redis hilang dianggap 0 | `TestEvaluate` (redis key lost) |
| V5: kode tiket dobel tidak dicek | `TestEvaluate` (duplicate code) |
| V6: `PAID_AFTER_EXPIRY` diabaikan | `TestEvaluate` (late payment) |
| V7: "stabil" tanpa menunggu PENDING_PAYMENT | `TestEvaluate` (`settled`) |

Query SQL `takeSnapshot` diuji oleh run sungguhan: lulus (`dev-500`, `war-5000-a`) dan dua jenis gagal yang berbeda
(`smoke-100` kurang terjual, `experiment-no-lua` oversell + order menggantung), angka cocok dengan k6.

### Gates

- gofmt/goimports 0 file, `go mod tidy` bersih, vet + golangci-lint 3 tag set bersih, 0 `nolint` (dua yang sempat
  tertulis di `cmd/loadtest` diganti penanganan error sungguhan sebelum commit; branch eksperimen juga lolos lint
  tanpa skip), `sqlc diff` bersih, `make build`, `make test` ok, `sh -n loadtest/stack.sh` ok.
- `make test-integration GOFLAGS=-count=1`: 31/31 paket ok, 0 race (3 m 07 s). `make test-e2e` ok (91 s).
- Coverage `cmd/loadtest` 16.9 %: logika keputusan (`Evaluate`, `guardDatabase`, `parseCategories`, `buyerIP`)
  diuji unit; sisanya I/O (migrasi, `COPY`, HTTP, query) yang dibuktikan oleh empat run sungguhan.
- Lingkungan: stack load test dimatikan (`make loadtest-down`: 0 container `warticket-loadtest-*`, 0 proses);
  container dev dan proyek lain tidak disentuh; DB dev tidak dipakai.

## RIZ-38 — W5-05 Load test, tuning & hasil di README

- **Branch:** `rizqsyafriano/riz-38-w5-05-jalankan-load-test-tuning-catat-hasil-di-readme` (dari `main` `80c6787`)
- **Linear:** Backlog → In Progress → Done setelah merge PR #34 (2026-12-17)
- **Kode:** `PPROF_ADDR` (config, `httpserver.PprofHandler`/`RunPprof`, API + worker), `singleflight` di
  `catalog.Service.GetEventDetail`, `waitingroom.SpreadRetryAfter` (design D12). Load test: Postgres
  `pg_stat_statements`, semua data container di tmpfs, `stack.sh profile`, `measure.sh`, `tools/*.py`, seed menulis
  token admin. Tanpa migrasi.
- **Keputusan:** W25–W32 di matrix.

### Alur investigasi (data dulu, satu perubahan per run)

1. `baseline` (kode `main`): 9/9, tapi join p95 2,3 s. Profil CPU API: ±28 % satu core — bukan CPU. Access log: join
   p95 sisi server 2,2 s → waktu habis di dalam API, menunggu sesuatu.
2. Hipotesis stampede cache event. Bukti pertama (`pg_stat_user_tables.idx_scan` pada `events`) **ternyata tidak
   valid**: FK check dari `tickets`/`reservations` ikut terhitung (fix 1 tidak mengubahnya). Diganti
   `pg_stat_statements`: 4.374 `GetEventByID` untuk 5.000 join (`baseline-3`).
3. Variansi antar-run besar (`baseline-2`: join p95 sisi server 680 ms; `baseline-3`: 3,5 s; reservasi p95 147 → 3.184
   ms pada kode yang sama). Sejak itu klaim memakai median ≥ 3 run atau hitungan deterministik.
4. Fix 1 singleflight → 1.142–1.262 `GetEventByID` (9/9 run). Dump goroutine saat burst (`fix1-singleflight-2`):
   2.320 goroutine menunggu koneksi Redis (`ConnPool.waitTurn`, pool default 60).
5. Percobaan pool Redis 200: 252 lalu 2.932 penunggu di dua run → tidak konsisten, **tidak dipakai**. Sampel
   goroutine tiap 3 s: menunggu pool hanya di detik pertama; tidak ada yang menjelaskan lonjakan reservasi.
6. Timeline per 2 detik dari access log: polling status bergelombang ±4.000 tiap 10 s, reservasi/checkout di gelombang
   itu sampai 10× lebih lambat. Fix 2 `retry_after` diacak → gelombang hilang, status p95 8–20 ms (4/4 run).
7. Sisa: 34 goroutine menunggu koneksi PostgreSQL di t≈9 s → `DB_MAX_CONNS=30`: 0, 35, 0 dan 69 di empat run dengannya → tidak
   terbukti; dipertahankan hanya di `loadtest.env`.
8. Konfirmasi konfigurasi akhir (`final-confirm`, `final-confirm-2`) dan ablation tanpa fix 2 (gelombang kembali).

### Temuan lain

- **RabbitMQ load test gagal start (sekali, lalu terulang):** `.erlang.cookie` tidak terbaca. Penyebab: image
  RabbitMQ/Redis mendeklarasikan volume anonim, dan `compose down` tanpa `-v` meninggalkannya. Perbaikan: semua data
  di tmpfs + `down -v` (hanya project `warticket-loadtest`). Hasil run gagal saat itu (`fix2-redis-pool-200`
  percobaan pertama, 100 % gagal koneksi) dihapus dan run diulang; driver kini berhenti bila seed gagal.
- **Volume anonim yang tertinggal:** 28 volume dangling dibuat sejak 10:00 hari ini (load test RIZ-37/38 dan
  Testcontainers), 62 lebih lama. Volume anonim tidak berlabel project, jadi kepemilikannya tidak bisa dibuktikan;
  **tidak ada yang dihapus** — daftar dan usulan pembersihan ada di laporan akhir untuk keputusan pemilik.
- **Dashboard di bawah beban:** stats p95 sisi server 65 ms (`final-confirm`), di atas target RIZ-36 50 ms di satu
  dari dua run (lihat W16).
- `fix1-singleflight` dijalankan dua kali dengan nama sama; file hasil adalah run kedua (dengan
  `pg_stat_statements`). Run pertama tidak dilaporkan.

### Mutation test

| Mutasi | Test yang gagal |
|---|---|
| S1: singleflight dengan key unik per panggilan (tidak berbagi) | `TestGetEventDetailConcurrentMissesShareOneLoad` |
| S2: load terikat pada context pemanggil pertama | `TestGetEventDetailCancelledCallerDoesNotFailTheOthers` |
| S3: slice kategori dibagi antar-pemanggil | `TestGetEventDetailConcurrentMissesShareOneLoad` |
| J1: `view` memakai `RetryAfter` tanpa pengacakan | `TestWaitingViewSpreadsRetryAfter` |
| J2: `SpreadRetryAfter` tidak mengacak | `TestSpreadRetryAfter`, `TestWaitingViewSpreadsRetryAfter` |
| J3: pengacakan bisa melewati batas atas | `TestSpreadRetryAfter` |
| P1: `PPROF_ADDR` alamat apa pun diterima | config `PPROF_ADDR on every interface/private/0.0.0.0` |
| P2: host kosong (`:6060`, semua interface) dianggap loopback | config `PPROF_ADDR on every interface` |
| P3: pprof di-mount di router API | `TestPprofOnlyOnItsOwnHandler` |

### Gates

- gofmt/goimports 0 file, `go mod tidy` (hanya `golang.org/x/sync` jadi dependensi langsung, `go.sum` tetap), vet +
  golangci-lint 3 tag set bersih, 0 `nolint`, `sqlc diff` bersih, `make build`, `make test` ok, `sh -n` skrip ok.
- `make test-integration GOFLAGS=-count=1`: 31/31 paket ok, 0 race (2 m 20 s). `make test-e2e` ok (105 s).
- Coverage: `internal/catalog` 71.5 %, `internal/waitingroom` 82.9 %, `internal/platform/httpserver` 85.7 %,
  `internal/platform/config` 90.3 %.
- Lingkungan: stack load test dimatikan (0 container `warticket-loadtest-*`, 0 proses); DB dev tidak dipakai;
  container dev dan proyek lain tidak disentuh.

