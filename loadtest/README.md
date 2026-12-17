# Load test: 5.000 pembeli rebutan 1.000 tiket

Skrip k6 yang mensimulasikan jam buka penjualan: semua pembeli mulai bersamaan, join waiting room, polling status
sampai dapat token admission (menghormati `retry_after_seconds`), reservasi 1 tiket, lalu checkout dengan
`Idempotency-Key`. Pembayaran berjalan sendiri: payment simulator memakai `AUTO_PAY=true` dan memanggil webhook.
Setelah itu `verify` memeriksa data akhir di PostgreSQL dan Redis: yang penting bukan cuma cepat, tapi **benar**.

## Cara menjalankan

Butuh Docker (Compose v2), Go, `curl`. k6 tidak perlu di-install: `stack.sh` menyalin binary k6 v2.4.0 dari image
resmi `grafana/k6` (di-pin dengan digest) ke `loadtest/.bin/`.

```sh
make loadtest-seed     # stack baru yang kosong + 1 event 1.000 tiket (VIP 200, Festival 800) + 5.000 pembeli
make loadtest-run      # k6: 5.000 VU mulai bersamaan; ringkasan ke loadtest/results/
make loadtest-verify   # cek data akhir; exit code ≠ 0 kalau ada oversell atau angka tidak pas
make loadtest-down     # matikan proses dan container load test
```

Ukuran kecil untuk laptop/dev (pembeli tetap 5× jumlah tiket):

```sh
make loadtest-seed LT_USERS=500 LT_CATEGORIES=VIP:20,Festival:80
make loadtest-run RUN=dev-500
make loadtest-verify RUN=dev-500
```

`RUN=<nama>` memberi nama file hasil (`<nama>.summary.json`, `.summary.txt`, `.verify.json`); tanpa `RUN` namanya
timestamp. `VUS=<n>` menjalankan sebagian pembeli saja. Variabel lain di kepala `war.js` (`SOLDOUT_GRACE`,
`MAX_DURATION`, `BASE_URL`).

### Apa yang dijalankan

| Bagian | Di mana | Catatan |
|---|---|---|
| PostgreSQL 16, Redis 7.4, RabbitMQ 3.13, Mailpit | [`docker-compose.yml`](docker-compose.yml), project Compose `warticket-loadtest` | Port sendiri (15436, 16382, 15673, 11025) hanya di `127.0.0.1`; data Postgres di tmpfs, jadi tiap `loadtest-seed` mulai dari DB kosong |
| API, worker, payment simulator | proses lokal, di-build ke `loadtest/.bin/` oleh [`stack.sh`](stack.sh) | Log dan PID di `loadtest/.run/` (atau `LOADTEST_RUN_DIR`); `stack.sh down` hanya mematikan PID yang dia catat |
| Konfigurasi | [`loadtest.env`](loadtest.env) | Secret khusus load test, bukan milik lingkungan mana pun |
| Seed dan verify | [`cmd/loadtest`](../cmd/loadtest) | **Menolak** database selain `warticket_loadtest` di loopback, jadi DB dev tidak pernah tersentuh |

API dan payment simulator sengaja jalan di host yang sama: simulator harus bisa memanggil webhook API (di dev,
container paysim memanggil `host.docker.internal`, yang dari WSL tidak sampai ke API).

### Keputusan skrip

- **Login.** Seed membuat 5.000 user lewat `COPY` dengan satu hash bcrypt, lalu membuat access token-nya langsung
  (`users.json`, dibaca k6 lewat `SharedArray`). Login 5.000× via API hanya akan mengukur bcrypt cost 12, bukan
  war-nya. Event dibuat lewat `POST /v1/admin/events`, jalur yang sama dengan admin.
- **Rate limit tidak dilonggarkan.** API memercayai `X-Forwarded-For` hanya dari loopback
  (`TRUSTED_PROXIES=127.0.0.1/32,::1/128`), tempat k6 berjalan; tiap VU mengirim alamatnya sendiri (10.x.y.z),
  sehingga batas join 10/menit per IP berlaku per pembeli, persis seperti pembeli sungguhan di belakang proxy.
- **`http_req_failed{type:unexpected}`.** Jawaban bisnis bukan kegagalan: tiap endpoint punya `expectedStatuses`
  (reserve: 201/403/409, checkout: 201/409/410, join/status: 200), jadi `http_req_failed` hanya menghitung yang
  tidak terduga (5xx, 429, timeout, error koneksi). Threshold: `http_req_failed < 1%`.
- **Threshold latensi** `http_req_duration{endpoint:reserve} p(95) < 300ms` adalah angka awal dari issue; tidak
  diubah supaya lulus.
- **Kategori.** Pembeli memilih kategori sebanding kuota; kalau `SOLD_OUT`, coba kategori lain dengan token yang
  sama (admission dikembalikan saat reservasi gagal, design D6).
- **Habis.** Pembeli yang melihat `SOLD_OUT` di antrean tetap polling `SOLDOUT_GRACE` detik (default 30) sebelum
  pergi, karena stok bisa kembali kalau ada hold yang kedaluwarsa (design D8).
- **Metric** sesuai issue: `reservation_success`, `sold_out`, `checkout_success`, `time_in_queue`, ditambah
  `unexpected_outcome` (alur yang berhenti karena jawaban tak terduga).

### Yang diperiksa `verify`

Menunggu sampai stabil (tidak ada HELD, PENDING_PAYMENT, outbox pending; tiket sudah terbit) maksimal 5 menit,
lalu 9 cek; satu saja gagal → exit 1:

1. `SUM(qty)` order PAID = jumlah tiket (1.000)
2. `SUM(sold)` = 1.000
3. tidak ada kategori yang terjual/ditahan melebihi kuota (oversell)
4. stok Redis = kuota − sold − hold − pending, per kategori
5. stok Redis = 0
6. tidak ada tiket dobel: jumlah tiket = tiket PAID, kode unik, tiap order PAID punya tiket sejumlah qty, tidak ada
   tiket untuk order yang tidak PAID
7. outbox pending = 0
8. tidak ada reservasi/order menggantung
9. tidak ada `PAID_AFTER_EXPIRY` (dibayar tanpa dapat tiket)

## Mesin

| | |
|---|---|
| Laptop | AMD Ryzen 7 7735HS (8 core / 16 thread), RAM 15 GB, Windows 11 Home |
| Linux | WSL2 kernel 6.6.87.2, dibatasi `.wslconfig`: **6 CPU, 4 GB RAM**, swap 2 GB |
| Docker | Engine 28.5.2 (di VM WSL yang sama) |
| Software | Go 1.26.8, k6 v2.4.0 |

**Semuanya di satu mesin:** k6, API, worker, payment simulator, PostgreSQL, Redis, RabbitMQ berbagi 6 CPU dan 4 GB
yang sama, ditambah stack dev yang tetap menyala. Angka latensi di sini mengukur laptop ini, bukan kapasitas
server; jangan dibaca sebagai klaim production-ready.

## Hasil (RIZ-37)

| Run | Pembeli / tiket | Reservasi / checkout sukses | Sold out | Unexpected | p95 reserve | p95 join | Verify |
|---|---|---|---|---|---|---|---|
| [`smoke-100`](results/smoke-100.summary.txt) | 100 / 1.000 | 100 / 100 | 0 | 0 % | 104 ms | 178 ms | ❌ 3 cek gagal: memang hanya 100 terjual (bukti verify bisa gagal) |
| [`dev-500`](results/dev-500.summary.txt) | 500 / 100 | 100 / 100 | 400 | 0 % | 186 ms | 152 ms | ✅ 9/9, tepat 100 |
| [`war-5000-a`](results/war-5000-a.summary.txt) | 5.000 / 1.000 | **1.000 / 1.000** | 4.000 | **0 %** | **5.148 ms** | 4.634 ms | ✅ **9/9, tepat 1.000 terjual** |
| [`experiment-no-lua`](results/experiment-no-lua.summary.txt) | 5.000 / 1.000 | **1.604** / 1.604 | 3.396 | 0 % | 170 ms | 1.081 ms | ❌ 3 cek gagal: oversell (lihat di bawah) |

`war-5000-a`: 35.214 request dalam 64,6 detik (545 req/s), 0 request tak terduga, log API/worker/simulator
0 ERROR dan 0 WARN. Ketepatannya lulus, **latensinya tidak**: threshold p95 reserve < 300 ms gagal (k6 exit 99).
Penyebab yang terlihat: semua 5.000 VU membuka join dalam detik pertama, dan mesin kehabisan RAM: k6 sendiri
memakai puncak 1,45 GiB RSS untuk 5.000 VU (±0,3 MiB per VU; 500 VU = 204 MiB), sehingga VM menulis ±190 MiB ke
swap, di 43 dari 79 detik sampel ([`war-5000-a.vmstat.txt`](results/war-5000-a.vmstat.txt), kolom `so` dalam
KiB/s). Latensi run ini ikut mengukur swap laptop. Analisis (pprof) dan perbaikan dengan
ukuran sebelum/sesudah adalah scope W5-05 (RIZ-38).

### Eksperimen: tanpa Lua, terjadi oversell

Branch [`experiment/riz-37-no-lua-oversell`](https://github.com/rizzsv/warticket-flashsale/tree/experiment/riz-37-no-lua-oversell)
(tidak di-merge) menambah `EXPERIMENT_RESERVE_GETSET=1`: cek stok dan pengurangan jadi dua perintah, `GET` lalu
`SET`, alih-alih satu script Lua. Hasil dengan skenario dan ukuran yang sama:

- **1.604 reservasi dan 1.604 checkout sukses untuk 1.000 tiket**: dua request membaca stok yang sama lalu
  sama-sama "mengambil" tiket yang sama. Latensi reserve malah lebih rendah (tidak ada script), dan salah.
- PostgreSQL menjadi pertahanan terakhir: `CHECK (sold <= quota)` menolak 604 pembayaran kelebihan, jadi tiket
  yang terbit tetap 1.000 dan tidak ada kode dobel.
- Tapi **604 pembeli sudah membayar tanpa dapat tiket**: order mereka tertahan `PENDING_PAYMENT` dan API mencatat
  604 ERROR `payment received but category quota is exhausted; refund required`.
- `verify` gagal (exit 1): oversell (Festival 800 + 567 menggantung dari kuota 800, VIP 200 + 37), stok Redis ≠
  PostgreSQL (−567 / −37), 604 order menggantung.

Pelajaran: constraint database mencegah tiket dobel, tapi tidak mencegah uang pembeli diambil untuk tiket yang tidak
ada. Pengurangan stok yang atomik di Redis (Lua, [ADR-002](../docs/adr/002-stok-atomik-di-redis.md)) yang mencegah
itu sejak awal.

## Batasan

- Satu laptop untuk generator dan sistem: CPU dan RAM saling berebut, dan pada 5.000 VU VM sudah swap.
- k6 dan API lewat loopback, jadi tanpa latensi jaringan sungguhan.
- RabbitMQ, Redis, dan PostgreSQL masing-masing satu instance tanpa replikasi; data Postgres di tmpfs (tanpa
  fsync ke disk), lebih cepat dari disk sungguhan.
- Token admission dan antrean ada di Redis tanpa persistence khusus (lihat design waiting room); load test ini tidak
  menguji Redis mati di tengah war.
