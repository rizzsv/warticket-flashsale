# W5 Execution Log — Waiting Room, Rate Limit & Load Test

| Issue | Title | Status |
|---|---|---|
| RIZ-34 | W5-01 Waiting room virtual dengan token giliran | ✅ Done (PR #30, squash-merge) |
| RIZ-35 | W5-02 Rate limiting token bucket di Redis | ✅ Done (PR #31, squash-merge) |
| RIZ-36 | W5-03 Dashboard admin | ⬜ Backlog |
| RIZ-37 | W5-04 Skrip load test k6 | ⬜ Backlog |
| RIZ-38 | W5-05 Load test, tuning & hasil di README | ⬜ Backlog |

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
