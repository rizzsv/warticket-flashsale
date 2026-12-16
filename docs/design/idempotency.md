# Idempotency-Key

Dokumen ini menjelaskan pola `Idempotency-Key` yang diimplementasikan di
[`internal/platform/idempotency`](../../internal/platform/idempotency) (issue `RIZ-21`, W3-01).
Middleware ini dipasang pada route yang menimbulkan efek: saat ini `POST /v1/checkout` (`RIZ-22`,
dirangkai setelah `RequireAuth` di `cmd/api`). Route yang belum dibungkus tidak terpengaruh.

## Tujuan

Retry (user menekan tombol berkali-kali, aplikasi mobile retry setelah koneksi putus) tidak boleh
menghasilkan efek ganda (order ganda / double charge). Request ulang dengan key yang sama
mengembalikan respons yang sama persis tanpa mengulang efeknya.

## Kontrak HTTP

| Kondisi | Respons |
|---|---|
| Header `Idempotency-Key` tidak ada | `400 IDEMPOTENCY_KEY_REQUIRED` |
| Header bukan UUID | `400 IDEMPOTENCY_KEY_INVALID` |
| Tidak terautentikasi (middleware dipasang setelah auth) | `401 UNAUTHORIZED` |
| Body melebihi 1 MiB | `413 REQUEST_TOO_LARGE` |
| Key baru | handler dijalankan, respons disimpan lalu dikirim |
| Key sama + payload sama, selesai (`COMPLETED`) | respons tersimpan dikirim ulang + header `Idempotent-Replayed: true` |
| Key sama + payload sama, masih `IN_PROGRESS` | `409 IDEMPOTENCY_IN_PROGRESS` + `Retry-After: 1` |
| Key sama + payload berbeda | `422 IDEMPOTENCY_KEY_REUSED` |
| Handler membalas `5xx` | baris key dihapus (client boleh retry); respons tetap dikirim |
| Handler membalas `2xx`/`4xx` | disimpan (hasil deterministik) dan di-replay |

Replay mengembalikan status code, body (byte-identik, disimpan sebagai `BYTEA`), serta seluruh header
aplikasi yang ditulis oleh handler (misalnya `Content-Type`, `Location`), kecuali header hop-by-hop /
transport / sensitif (`Connection`, `Content-Length`, `Date`, `Keep-Alive`, `Set-Cookie`,
`Transfer-Encoding`, `Upgrade`, dan `Idempotent-Replayed`). Header dari middleware luar seperti
`X-Request-ID` tetap dihasilkan unik per HTTP call.

`request_hash = sha256(method \0 request-URI \0 body)` (separator NUL mencegah ambiguitas
penggabungan; query string ikut dihitung). Key dipisah per user: primary key `(user_id, key)`.

## State machine

```mermaid
stateDiagram-v2
    [*] --> IN_PROGRESS : INSERT ... ON CONFLICT DO NOTHING (request pertama)
    IN_PROGRESS --> COMPLETED : handler 2xx/4xx, UPDATE ... WHERE lock_token = token
    IN_PROGRESS --> [*] : handler 5xx / panic / respons terlalu besar, DELETE (boleh retry)
    IN_PROGRESS --> IN_PROGRESS : stale lock + payload sama, diambil alih (token baru)
    COMPLETED --> IN_PROGRESS : TTL 24 jam lewat, diambil alih (payload apa pun)
    COMPLETED --> [*] : cleanup worker (created_at < now() - TTL)
```

## Alur request

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant M as Middleware
    participant DB as PostgreSQL (idempotency_keys)
    participant H as Handler

    C->>M: POST (Idempotency-Key, body)
    M->>M: validasi key (UUID), baca body, hitung request_hash
    M->>DB: INSERT IN_PROGRESS ON CONFLICT DO NOTHING
    alt baris baru (1 row)
        M->>H: jalankan handler (respons ditangkap)
        H-->>M: status + body
        alt 5xx / panic
            M->>DB: DELETE WHERE lock_token = token
        else 2xx / 4xx
            M->>DB: UPDATE COMPLETED WHERE lock_token = token
        end
        M-->>C: respons asli
    else konflik
        M->>DB: UPDATE (reclaim) bila TTL habis / lock stale + payload sama
        alt berhasil reclaim
            M->>H: jalankan handler
        else tidak
            M->>DB: SELECT baris
            alt hash berbeda
                M-->>C: 422
            else IN_PROGRESS
                M-->>C: 409
            else COMPLETED
                M-->>C: replay + Idempotent-Replayed: true
            end
        end
    end
```

## Keputusan desain

1. **PostgreSQL sebagai sumber kebenaran, bukan memori proses.** Dua instance API berbagi state yang
   sama; kunci atomisitasnya adalah primary key `(user_id, key)`. Tidak ada pola "cek lalu insert".
2. **Setiap transisi adalah satu statement atomik** (`ClaimKey`, `ReclaimKey`, `CompleteKey`,
   `ReleaseKey`), sehingga tidak ada lock panjang dan tidak ada transaksi terbuka selama handler
   berjalan (handler boleh memanggil sistem lain tanpa menahan lock DB).
3. **Ownership token (`lock_token`).** `Complete` dan `Release` hanya berlaku bila token masih milik
   pemanggil. Owner lama ("zombie") yang terlambat tidak bisa menimpa hasil owner baru
   (`ErrLockLost`).
4. **Recovery dari proses mati.** Baris `IN_PROGRESS` yang `locked_at`-nya lebih tua dari
   `IDEMPOTENCY_LOCK_TIMEOUT` (default `60s`) boleh diambil alih, hanya untuk payload yang sama,
   dengan token baru. Tanpa ini client yang retry setelah crash akan terkunci selamanya di `409`.
5. **TTL 24 jam (`IDEMPOTENCY_TTL`).** Key yang kedaluwarsa dapat dipakai ulang (juga untuk payload
   berbeda) lewat `ReclaimKey` saat diakses. `cmd/worker` juga menghapus baris kedaluwarsa tiap
   `IDEMPOTENCY_CLEANUP_INTERVAL` (default `1h`) hanya untuk membatasi ukuran tabel. Semua
   perbandingan waktu memakai `now()` database sehingga konsisten lintas instance.
6. **Persist dengan context terpisah.** `Complete`/`Release` memakai `context.WithoutCancel` +
   timeout 5 detik agar client yang memutus koneksi tidak meninggalkan key `IN_PROGRESS`.

## Batasan yang diketahui

- Penyimpanan respons dan efek bisnis **bukan satu transaksi** (handler dapat memanggil sistem
  lain). Jika proses mati setelah efek terjadi tetapi sebelum `Complete`, retry setelah lock timeout
  akan menjalankan handler lagi. Karena itu efek bisnis harus tetap dilindungi constraint domain;
  untuk checkout dijaga `orders.reservation_id UNIQUE` (`RIZ-22`).
- Jika `Complete` gagal setelah handler sukses, client tetap menerima respons asli; key tetap
  `IN_PROGRESS` sampai lock stale (dicatat sebagai error log).
- Respons yang lebih besar dari 1 MiB tidak dapat di-replay setia, sehingga key dilepas (warn log).
- Webhook masuk tidak memakai middleware ini; idempotensinya memakai `event_id`/`payment_ref`
  unik (`RIZ-24`).

## Konfigurasi

| Variabel | Default | Fungsi |
|---|---|---|
| `IDEMPOTENCY_TTL` | `24h` | Masa berlaku key dan replay |
| `IDEMPOTENCY_LOCK_TIMEOUT` | `60s` | Batas `IN_PROGRESS` sebelum dianggap stale |
| `IDEMPOTENCY_CLEANUP_INTERVAL` | `1h` | Frekuensi penghapusan key kedaluwarsa di worker |

## Cara memakai di route

```go
store, _ := idempotency.NewPostgresStore(pgPool, cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout)
idem := idempotency.New(store, func(r *http.Request) (uuid.UUID, bool) {
    id, ok := auth.UserFromContext(r.Context())
    return id.UserID, ok
}, log)

r.With(requireAuth, idem.Handler).Post("/v1/checkout", checkoutHandler)
```

## Pengujian

- Unit (`middleware_test.go`, store in-memory): replay berurutan, validasi key, payload berbeda,
  duplikat paralel (`409`), 50 request paralel → 1 eksekusi, isolasi antar user, 5xx melepas key,
  4xx disimpan, panic melepas key, kegagalan store, batas body/respons.
- Integration (`idempotency_integration_test.go`, PostgreSQL asli via Testcontainers): replay
  byte-identik, 20 duplikat paralel saat owner `IN_PROGRESS` → semua `409`, 30 request pertama
  berlomba → 1 pemenang, kedaluwarsa TTL, pemulihan setelah crash (stale lock + token zombie),
  kepemilikan `Release`, `DeleteExpired`, replay body biner.
