# Hasil Pengerjaan Coding Test: docproc

Dokumen ini untuk pemeriksa. Isinya hasil verifikasi yang dijalankan sungguhan (output disalin apa adanya,
dipersingkat bila panjang), checklist setiap poin soal beserta buktinya, dan cara mengulang pemeriksaan sendiri.
Penjelasan desain lengkap ada di [README.md](README.md); jawaban esai di [docs/answers.md](docs/answers.md).

## 1. Ringkasan

| Pemeriksaan | Perintah | Hasil |
|---|---|---|
| Kompilasi | `go build ./...` | **lulus** |
| Static check | `go vet ./...` dan `go vet -tags integration ./...` | **tidak ada temuan** |
| Format | `gofmt -l .` | **bersih** (tidak ada file) |
| Unit test + race detector | `go test -race ./...` | **lulus**: 29 test, 36 subtest |
| Syarat soal bagian VI | `go test -race -count=10 ./...` | **lulus**, sekitar 3 detik |
| Stress beberapa jumlah CPU | `go test -race -count=10 -cpu 1,2,8 ./docproc` | **lulus** |
| Coverage paket inti | `go test -cover ./docproc` | **89,7%** statement |
| Integration test PostgreSQL 16 | `go test -race -tags integration ./pgrepo/...` | **lulus**: 8 test (juga lulus `-count=5`) |
| Coverage repository PostgreSQL | `go test -cover -tags integration ./pgrepo/` | **75,9%** statement |
| Demo end-to-end | `go run ./cmd/demo -docs 30 -fail-rate 0.4` | batch **COMPLETED**, tidak ada dokumen tertinggal |

Lingkungan uji: Go 1.27.4 darwin/amd64, macOS 15.8.3, Intel Core i5-8257U @ 1.40GHz (4 core / 8 thread).
`go.mod` mensyaratkan Go 1.25 atau lebih baru (memakai `sync.WaitGroup.Go` dan `testing.B.Loop`).

## 2. Cara memeriksa ulang (sekitar 3 menit)

```bash
go build ./...
go vet ./...
go test -race -count=10 ./...                    # syarat soal
go test -race -count=1 -v ./docproc | grep -E '^(--- |ok)'
go test -run '^$' -bench . -benchmem ./docproc   # benchmark
go test -race -tags integration ./pgrepo/...     # PostgreSQL asli; run pertama ±1 menit (unduh binary)
go run ./cmd/demo -docs 30 -fail-rate 0.4        # alur lengkap dengan callback HTTP
```

Integration test tidak butuh Docker: tanpa env, test mengunduh dan menjalankan PostgreSQL 16 embedded. Untuk
memakai PostgreSQL sendiri, isi `DOCPROC_PG_DSN` dengan database kosong/khusus test (tabelnya di-TRUNCATE).
Pintasan: `make race10`, `make bench`, `make integration`, `make demo`.

## 3. Checklist per bagian soal

### II. Ketentuan sistem

| Ketentuan | Status | Implementasi | Bukti (test) |
|---|---|---|---|
| Maks 3 request ke Principal bersamaan, global lintas batch | ✅ | `Service.sem` (buffered channel milik Service) | `TestConcurrencyLimit_SingleBatch`, `TestConcurrencyLimit_GlobalAcrossBatches`, `TestPG_ProcessBatchConcurrencyAndCallbacks` |
| Maks 3 percobaan per dokumen (1 + 2 retry) | ✅ | claim mensyaratkan `attempt_count < MaxAttempts`; CHECK constraint di DB | `TestRetryLimit`, `TestPG_RetryLimitAndBackoff` |
| SUCCESS tidak diproses ulang | ✅ | claim hanya dari PENDING; update FAILED hanya dari PROCESSING | `TestSuccessIsNotReprocessed` |
| Callback idempotent | ✅ | `callback_id` dicek dan disimpan atomik (mutex / UNIQUE INDEX + `ON CONFLICT DO NOTHING`) | `TestHandleCallback_DuplicateSequential`, `_DuplicateParallel` |
| Callback FAILED terlambat tidak mengubah SUCCESS | ✅ | `UPDATE ... WHERE status = 'PROCESSING'` | `TestHandleCallback_Transitions`, `_SuccessAndFailedRace` |
| `context.Context` (cancel, timeout) di seluruh alur | ✅ | semua fungsi menerima ctx; `WithSubmitTimeout` | `TestProcessBatch_ContextCancel`, `_ContextDeadline`, `TestProcessDocument_SubmitTimeout` |
| Aman untuk akses bersamaan (`go test -race`) | ✅ | lihat bagian 4 | `TestMixedConcurrentWorkload` + seluruh suite `-race -count=10` |

### III dan IV. Kontrak dan 6 fungsi wajib

Nama dan signature sesuai kontrak di [docproc/service.go](docproc/service.go). `NewService(repo, client)` tetap
bisa dipanggil persis seperti kontrak; opsi tambahan bersifat variadic.

| Fungsi | Perilaku yang diminta | Status |
|---|---|---|
| `CreateBatch` | simpan batch + dokumen PENDING; `batchNo` sama tidak membuat batch ganda | ✅ mengembalikan `ErrBatchAlreadyExists`, juga saat 32 goroutine memanggil bersamaan |
| `ProcessBatch` | proses PENDING secara concurrent (maks 3), berhenti rapi saat ctx batal, tanpa goroutine leak | ✅ worker pool + semaphore global, `wg.Wait()` sebelum return, diverifikasi `goleak` |
| `ProcessDocument` | claim atomik, `Submit`, error menjadi FAILED + LastError, skip SUCCESS/sedang diproses tanpa error fatal | ✅ skip mengembalikan `nil`; lock tidak dipegang selama `Submit` |
| `HandleCallback` | idempotent; SUCCESS selalu boleh dari PROCESSING/FAILED; FAILED tidak menimpa SUCCESS | ✅ |
| `RetryFailed` | FAILED dengan `attempt_count < MaxAttempts` menjadi PENDING; kembalikan jumlahnya | ✅ juga menghormati backoff (`next_retry_at`) |
| `GetBatchStatus` | jumlah dokumen per status | ✅ keempat status selalu ada (termasuk 0), plus `State` PENDING/IN_PROGRESS/COMPLETED dan `Done` |

### V. Catatan teknis

| Catatan | Status | Di mana |
|---|---|---|
| Pembatasan concurrent global per service | ✅ | `Service.sem`, dibagi semua pemanggilan |
| Claim atomik: mutex (in-memory), `FOR UPDATE SKIP LOCKED` (PostgreSQL) | ✅ | `MemoryRepository.ClaimDocument`, `pgrepo.ClaimDocument`, query `q5`/`q5b` |
| Idempotency benar walau callback sama datang bersamaan dari dua goroutine | ✅ | diuji 64 goroutine (in-memory) dan 16 goroutine (PostgreSQL) |
| Tidak menahan lock saat `Submit` | ✅ | urutan: slot semaphore, claim (lock dilepas), `Submit`, tandai hasil |
| Error wrapping `%w` + sentinel error | ✅ | [docproc/errors.go](docproc/errors.go): `ErrBatchNotFound`, `ErrDocumentNotFound`, `ErrBatchAlreadyExists`, dll.; diuji dengan `errors.Is` di `TestNotFoundErrors` |
| Tanpa variabel global mutable | ✅ | semua state di `Service`/repository. `var` level paket di kode produksi hanya sentinel error dan pengecekan interface `var _ Repository = ...` (tidak pernah diubah). Di kode test, `pgrepo` punya `var pool` yang diisi sekali di `TestMain` lalu hanya dibaca |

### VI. Unit test 8 poin wajib

| # | Yang harus dibuktikan | Test | Yang di-assert |
|---|---|---|---|
| 1 | Batas maks 3 concurrent | `TestConcurrencyLimit_SingleBatch` (20 dokumen), `TestConcurrencyLimit_GlobalAcrossBatches` (4 batch paralel) | mock dengan counter atomic + barrier; `inflight == 3` saat barrier, `maxInFlight == 3` tepat, total 20 panggilan |
| 2 | Retry sesuai batas | `TestRetryLimit` | mock selalu gagal; `ProcessBatch` + `RetryFailed` 5 ronde; `Submit` tepat 3x per dokumen; `ProcessDocument` langsung pun tidak membuat percobaan ke-4 |
| 3 | Tidak diproses 2x oleh worker berbeda | `TestProcessDocument_NoDoubleProcessing` | 50 goroutine memanggil `ProcessDocument` ID sama, diulang untuk 3 attempt; `Submit` tepat 1x per attempt |
| 4 | Duplicate callback tanpa efek ganda | `TestHandleCallback_DuplicateSequential`, `_DuplicateParallel`, `_ReplayedFailedDoesNotFailNextAttempt` | sekuensial 5x dan paralel 64 goroutine; status akhir benar, record callback tepat 1, metric `CallbacksApplied == 1` |
| 5 | FAILED terlambat tidak menimpa SUCCESS | `TestHandleCallback_Transitions` (10 kasus table-driven), `_SuccessAndFailedRace` | SUCCESS lalu FAILED (ID berbeda) tetap SUCCESS; SUCCESS vs FAILED yang balapan selalu SUCCESS |
| 6 | Tidak ada race condition | `TestMixedConcurrentWorkload` | `ProcessBatch`, `HandleCallback` (tiap event dikirim 2x), `RetryFailed`, `GetBatchStatus` berjalan bersamaan di 3 batch; bersih di `-race`; semua dokumen berakhir SUCCESS dengan `Submit` ≤ 3 |
| 7 | Context cancellation | `TestProcessBatch_ContextCancel`, `_ContextDeadline`, `_AlreadyCancelled`, `TestProcessDocument_CancelBetweenClaimAndSubmitReleasesClaim` | return membungkus `context.Canceled`; `goleak.VerifyNone` bersih; 0 dokumen PROCESSING; dokumen bisa diselesaikan setelahnya |
| 8 | SUCCESS tidak diproses ulang | `TestSuccessIsNotReprocessed` | `ProcessBatch` 2x; `Submit` tidak dipanggil lagi untuk SUCCESS; hanya FAILED yang dikirim ulang |
| + | Submit timeout | `TestProcessDocument_SubmitTimeout` | error membungkus `ErrSubmitFailed`, `ErrSubmitTimeout`, `context.DeadlineExceeded`; dokumen FAILED dan bisa di-retry |
| + | Benchmark | `BenchmarkProcessBatch`, `BenchmarkHandleCallbackParallel` | lihat bagian 5 |
| + | Penjelasan tidak flaky | [README.md: Mengapa test tidak flaky](README.md#mengapa-test-tidak-flaky) | |

### VII. Query PostgreSQL ([db/queries.sql](db/queries.sql))

Semua query memakai parameter `$1, $2, ...`. Setiap statement di-*prepare* ke PostgreSQL 16 asli oleh
`TestQueriesFileIsValid`, jadi salah ketik atau salah tipe langsung membuat test gagal.

| # | Permintaan | Query | Diuji eksekusi |
|---|---|---|---|
| 1 | Dokumen per `batch_no`, urutan stabil | `q1_documents_by_batch_no`, `q1b_..._page` (keyset) | prepare |
| 2 | Jumlah per status per batch, termasuk 0 | `q2_status_counts_per_batch` (`FILTER (WHERE ...)`) | prepare; logika sama dipakai `CountByStatus` |
| 3 | Batch belum selesai | `q3_unfinished_batches` (`EXISTS`) | prepare |
| 4 | FAILED yang masih boleh retry | `q4_retryable_failed_documents`, `q4b_reset_retryable` | `TestPG_RetryLimitAndBackoff` |
| 5 | Claim PENDING dengan `FOR UPDATE SKIP LOCKED` + LIMIT dalam satu transaksi | `q5_claim_pending_documents`, `q5b_claim_document_by_id` | `TestQ5ClaimSkipLockedDisjoint`, `TestPG_ClaimSameDocumentConcurrently` |
| 6 | Cegah callback duplikat + insert idempotent | `q6_callback_unique_index`, `q6b_insert_callback_idempotent` | `TestPG_ProcessBatchConcurrencyAndCallbacks` |
| 7 | FAILED tidak menimpa SUCCESS, alur dalam satu transaksi | `q7a`–`q7d` (transaksi), `q7e` (satu statement) | `TestQ7eSingleStatementCallback`, `TestPG_ProcessBatchConcurrencyAndCallbacks` |
| 8 | Usulan index + urutan kolom, partial index, trade-off write | `q8a`–`q8c` + penjelasan | dieksekusi (DDL) |

Tambahan kolom/constraint di [db/schema.sql](db/schema.sql) dijelaskan alasannya di file itu dan di README:
`locked_at` (lease), CHECK `attempt_count <= max_attempts`, CHECK konsistensi lease, `applied` + `message` di
callback, UNIQUE INDEX `callback_id`, CHECK enum status, dan 3 index.

### VIII. Esai ([docs/answers.md](docs/answers.md))

| Bagian | Isi |
|---|---|
| A. SELECT lalu UPDATE tanpa locking | timeline dua worker, dampak ke Principal (kirim ganda, attempt salah), 4 mitigasi |
| B. Transaction vs row lock vs unique constraint | tabel masalah dan batasan masing-masing, kombinasi ketiganya di alur callback |
| C. Recovery bila Principal sukses tetapi DB gagal | lease `locked_at`, idempotency key / `request_id`, reconciliation, outbox, at-least-once vs exactly-once |
| D. EXPLAIN ANALYZE | cara membaca output, tanda masalah, langkah perbaikan, risiko di UPDATE/DELETE production |

Angka pada contoh output EXPLAIN di bagian D adalah **ilustrasi** untuk menjelaskan cara membaca, bukan hasil
pengukuran, dan sudah diberi label begitu di dokumennya.

### IX. Deliverables dan opsional

| Item | Status |
|---|---|
| Source code bisa `go build ./...` dan `go test -race ./...` | ✅ |
| 6 fungsi wajib | ✅ |
| Unit test | ✅ |
| ORM | ❌ tidak dipakai, keputusan sadar: SQL eksplisit pgx lebih jelas untuk SKIP LOCKED / ON CONFLICT / conditional update (alasan di README) |
| `db/schema.sql`, `db/queries.sql` | ✅ |
| `docs/answers.md` | ✅ |
| `README.md` (cara menjalankan, asumsi, keputusan desain, perbaikan) | ✅ |
| Opsional: Repository PostgreSQL + integration test | ✅ pgx v5 + embedded PostgreSQL 16 (pengganti testcontainers karena tidak perlu Docker) |
| Opsional: HTTP endpoint callback dengan validasi dan response code | ✅ 200/400/404/405/413/415/500, diuji `TestCallbackHandler` (12 kasus) |
| Opsional: exponential backoff dengan jitter | ✅ `ExponentialBackoff` (equal jitter), `TestExponentialBackoff`, `TestRetryFailed_RespectsBackoff` |
| Opsional: graceful shutdown + recovery PROCESSING lewat lease timeout | ✅ `RecoverStuck`, `RunRecovery`, `TestRecoverStuck`, `TestPG_CancelAndLeaseRecovery`; demo menangani Ctrl+C |
| Opsional: metrics dan structured logging | ✅ counter atomic (`Service.Metrics()`), `log/slog` (JSON di demo) |

## 4. Output asli

### 4.1 Build, vet, format

```text
go build ./... : OK
go vet: OK
gofmt -l: []
```

### 4.2 Unit test (`go test -race -count=1 -v ./docproc`, test level atas)

```text
--- PASS: TestCreateBatch_Validation (0.00s)
--- PASS: TestCreateBatch_DuplicateBatchNo (0.00s)
--- PASS: TestCreateBatch_ConcurrentSameBatchNo (0.00s)
--- PASS: TestNotFoundErrors (0.00s)
--- PASS: TestHandleCallback_Validation (0.00s)
--- PASS: TestGetBatchStatus_Lifecycle (0.00s)
--- PASS: TestExponentialBackoff (0.00s)
--- PASS: TestRetryFailed_RespectsBackoff (0.00s)
--- PASS: TestRecoverStuck (0.00s)
--- PASS: TestRunRecovery_StopsOnCancel (0.00s)
--- PASS: TestMemoryRepository_ReturnsCopies (0.00s)
--- PASS: TestCallbackHandler (0.00s)
--- PASS: TestConcurrencyLimit_SingleBatch (0.00s)
--- PASS: TestConcurrencyLimit_GlobalAcrossBatches (0.00s)
--- PASS: TestRetryLimit (0.00s)
--- PASS: TestProcessDocument_NoDoubleProcessing (0.00s)
--- PASS: TestHandleCallback_DuplicateSequential (0.00s)
--- PASS: TestHandleCallback_DuplicateParallel (0.00s)
--- PASS: TestHandleCallback_ReplayedFailedDoesNotFailNextAttempt (0.00s)
--- PASS: TestHandleCallback_Transitions (0.00s)
--- PASS: TestHandleCallback_SuccessAndFailedRace (0.00s)
--- PASS: TestMixedConcurrentWorkload (0.01s)
--- PASS: TestProcessBatch_ContextCancel (0.00s)
--- PASS: TestProcessBatch_ContextDeadline (0.03s)
--- PASS: TestProcessBatch_AlreadyCancelled (0.00s)
--- PASS: TestProcessDocument_CancelBetweenClaimAndSubmitReleasesClaim (0.00s)
--- PASS: TestSuccessIsNotReprocessed (0.00s)
--- PASS: TestProcessDocument_SubmitTimeout (0.04s)
--- PASS: TestProcessDocument_SubmitErrorAfterSuccessCallback (0.00s)
ok   docproc-service/docproc  1.692s
```

29 test level atas + 36 subtest, 0 gagal.

### 4.3 Syarat soal: race detector 10x

```text
$ go test -race -count=10 ./...
?    docproc-service/cmd/demo  [no test files]
ok   docproc-service/docproc   2.455s
?    docproc-service/pgrepo    [no test files]

$ go test -race -count=10 -cpu 1,2,8 ./docproc
ok   docproc-service/docproc   4.586s

$ go test -cover ./docproc
ok   docproc-service/docproc   0.480s  coverage: 89.7% of statements
```

`pgrepo` tampil "no test files" pada run biasa karena integration test memakai build tag `integration`
(lihat 4.4), supaya `go test ./...` tetap cepat dan tidak butuh database.

### 4.4 Integration test PostgreSQL 16 (`go test -race -tags integration -v ./pgrepo/`)

```text
--- PASS: TestQueriesFileIsValid (0.02s)
--- PASS: TestQ5ClaimSkipLockedDisjoint (0.04s)
--- PASS: TestQ7eSingleStatementCallback (0.02s)
--- PASS: TestPG_CreateBatchConcurrentSameNo (0.05s)
--- PASS: TestPG_ClaimSameDocumentConcurrently (0.02s)
--- PASS: TestPG_ProcessBatchConcurrencyAndCallbacks (0.05s)
--- PASS: TestPG_RetryLimitAndBackoff (0.03s)
--- PASS: TestPG_CancelAndLeaseRecovery (0.02s)
PASS
ok   docproc-service/pgrepo  51.881s

$ go test -cover -tags integration ./pgrepo/
ok   docproc-service/pgrepo  13.569s  coverage: 75.9% of statements
```

Sebagian besar dari 51 detik adalah start PostgreSQL embedded (ekstrak binary + `initdb`); test-nya sendiri
total di bawah 0,3 detik. Run `-count=5` juga lulus semua (40/40).

## 5. Benchmark

`go test -run '^$' -bench . -benchmem -benchtime=300x ./docproc`, mesin di bagian 1, Principal mock yang
langsung menjawab (mengukur overhead orkestrasi, bukan latensi jaringan):

| Benchmark | ns/op | B/op | allocs/op | Per dokumen |
|---|---:|---:|---:|---:|
| `ProcessBatch` 10 dokumen | 35.452 | 5.837 | 54 | ±3,5 µs |
| `ProcessBatch` 100 dokumen | 164.469 | 54.545 | 414 | ±1,6 µs |
| `ProcessBatch` 1.000 dokumen | 1.576.223 | 522.271 | 4.020 | ±1,6 µs |
| `HandleCallback` paralel (±50% duplikat) | 532,8 | 146 | 5 | n/a |

Biaya per dokumen konstan (±1,6 µs) dari 100 ke 1.000 dokumen, artinya skalanya linear. Dalam produksi,
throughput dibatasi oleh latensi Principal × 3 slot concurrent, bukan oleh overhead ini.

## 6. Demo end-to-end

`go run ./cmd/demo -docs 30 -fail-rate 0.4 -dup-rate 0.3`: repository in-memory, Principal simulasi yang
menolak sebagian request dan mengirim callback lewat **HTTP sungguhan** ke `POST /callbacks`, kadang 2x.

```text
round 1: IN_PROGRESS pending=0   processing=0   success=11  failed=19  (retryable 19) done=false
round 2: IN_PROGRESS pending=0   processing=0   success=16  failed=14  (retryable 14) done=false
round 3: IN_PROGRESS pending=0   processing=0   success=18  failed=12  (retryable 12) done=false
round 4: IN_PROGRESS pending=0   processing=0   success=19  failed=11  (retryable 10) done=false
round 5: COMPLETED   pending=0   processing=0   success=21  failed=9   (retryable 0) done=true

metrics:
{
  "SubmitTotal": 61,
  "SubmitAccepted": 44,
  "SubmitFailed": 17,
  "SubmitTimeouts": 0,
  "ClaimsSkipped": 0,
  "ClaimsReleased": 0,
  "CallbacksApplied": 44,
  "CallbacksIgnored": 0,
  "CallbacksDuplicate": 9,
  "RetriesScheduled": 31,
  "LeasesRecovered": 0
}
```

Cara membacanya:

- 61 `Submit` untuk 30 dokumen, di bawah batas 30 × 3 = 90. 9 dokumen berakhir FAILED setelah tepat 3 attempt
  (`retryable 0`).
- 9 callback dobel terdeteksi sebagai `DUPLICATE` dan tidak berefek; `CallbacksApplied` (44) sama dengan
  `SubmitAccepted` (44), artinya setiap request yang diterima Principal menghasilkan tepat satu perubahan status.
- Principal simulasi memakai seed tetap, jadi hasil akhirnya selalu 21 SUCCESS / 9 FAILED. Jumlah round bisa 4
  atau 5 karena jeda backoff memakai waktu nyata.

## 7. Keputusan yang perlu diketahui pemeriksa

| Topik | Keputusan | Alasan singkat |
|---|---|---|
| `CreateBatch` dengan `batchNo` yang sudah ada | error `ErrBatchAlreadyExists` | soal membolehkan "batch lama atau error yang jelas"; mengembalikan batch lama diam-diam bisa menyesatkan bila isi dokumennya berbeda |
| Ctx dibatalkan saat `Submit` sedang berjalan | dihitung 1 attempt, dokumen FAILED, bisa di-retry | request mungkin sudah sampai ke Principal; menghitungnya menjaga batas maks 3 kiriman |
| Ctx dibatalkan setelah claim, sebelum `Submit` | claim dilepas: PENDING, attempt dikembalikan | belum ada yang dikirim |
| Callback SUCCESS untuk dokumen FAILED | diterima (menjadi SUCCESS) | hasil Principal adalah kebenaran akhir (mis. setelah submit timeout atau lease recovery) |
| Callback duplikat di HTTP | 200, bukan 409 | callback sudah tercatat; kode 4xx bisa memicu retry tanpa henti dari Principal |
| `RetryFailed` | hanya reset ke PENDING, tidak langsung memproses | bagian "(opsional) memprosesnya" di kontrak; pemanggil menjalankan `ProcessBatch` |
| ORM | tidak dipakai | lihat bagian IX di atas |

## 8. Keterbatasan yang diketahui

Ditulis jujur supaya tidak perlu ditemukan sendiri; rencana perbaikan ada di
[README.md](README.md#hal-yang-akan-diperbaiki-bila-ada-waktu-tambahan).

1. Callback tidak membawa nomor attempt. Callback FAILED dari attempt lama yang tiba sangat terlambat, saat
   attempt berikutnya sedang PROCESSING, akan menggagalkan attempt baru itu. Perbaikan: `request_id` per attempt
   sebagai idempotency key ke Principal.
2. Batas 3 concurrent berlaku per instance (sesuai soal). Deploy multi-instance butuh limiter terdistribusi.
3. Integration test memakai embedded PostgreSQL, bukan testcontainers, karena mesin pengembangan tidak punya
   Docker. Run pertama perlu internet untuk mengunduh binary PostgreSQL.
