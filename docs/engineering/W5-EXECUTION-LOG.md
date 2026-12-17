# W5 Execution Log — Waiting Room, Rate Limit & Load Test

| Issue | Title | Status |
|---|---|---|
| RIZ-34 | W5-01 Waiting room virtual dengan token giliran | ✅ Done (PR #30, squash-merge) |
| RIZ-35 | W5-02 Rate limiting token bucket di Redis | ⬜ Backlog |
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
