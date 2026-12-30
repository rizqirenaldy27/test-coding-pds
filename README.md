# docproc: Bulk Document Processing ke Principal

Layanan Go yang mengirim dokumen dalam batch ke Principal API, menerima hasil akhir lewat callback asynchronous,
dan menjaga state machine dokumen tetap benar di bawah concurrency.

> **Untuk pemeriksa:** ringkasan hasil verifikasi (output test, benchmark, coverage, checklist per poin soal)
> ada di **[hasil.md](hasil.md)**.

## Daftar isi

Sesuai deliverable di soal (bagian IX), README ini memuat:

1. [Cara menjalankan](#cara-menjalankan)
2. [Asumsi](#asumsi)
3. [Keputusan desain](#keputusan-desain)
4. [Mengapa test tidak flaky](#mengapa-test-tidak-flaky) (diminta bagian VI)
5. [Hal yang akan diperbaiki bila ada waktu tambahan](#hal-yang-akan-diperbaiki-bila-ada-waktu-tambahan)

Pendukung: [Struktur](#struktur), [Pemakaian singkat](#pemakaian-singkat), [Peta test ke 8 poin wajib](#peta-test-ke-8-poin-wajib).

## Ringkasan deliverable

| Deliverable (soal bagian IX) | Lokasi | Status |
|---|---|---|
| Source code Go, `go build ./...` dan `go test -race ./...` | `docproc/`, `pgrepo/`, `cmd/demo/` | lulus |
| 6 fungsi wajib | [docproc/service.go](docproc/service.go) | lengkap |
| Unit test | `docproc/*_test.go` (29 test, 36 subtest) | lulus `-race -count=10` |
| ORM (nilai tambah) | tidak dipakai, alasan di [PostgreSQL dan ORM](#postgresql-dan-orm) | keputusan sadar |
| `db/schema.sql`, `db/queries.sql` | [db/](db/) | lengkap, divalidasi ke PostgreSQL |
| `docs/answers.md` | [docs/answers.md](docs/answers.md) | A, B, C, D |
| README.md | file ini | lengkap |
| Opsional: Repository PostgreSQL + integration test | [pgrepo/](pgrepo/) | 8 test lulus di PostgreSQL 16 |
| Opsional: HTTP callback endpoint | [docproc/http.go](docproc/http.go) | lengkap |
| Opsional: exponential backoff + jitter | [docproc/backoff.go](docproc/backoff.go) | lengkap |
| Opsional: graceful shutdown + recovery lease | `RecoverStuck`, `RunRecovery`, [cmd/demo](cmd/demo/main.go) | lengkap |
| Opsional: metrics + structured logging | [docproc/metrics.go](docproc/metrics.go), `log/slog` | lengkap |

Fitur utama:

- Repository **in-memory** (mutex) dan **PostgreSQL** (pgx v5, `FOR UPDATE SKIP LOCKED`)
- Unit test untuk 8 poin wajib, lulus `go test -race -count=10 ./...`
- Integration test di PostgreSQL 16 asli (embedded, tanpa Docker)

## Struktur

```text
.
├── docproc/                 # paket inti (package docproc)
│   ├── types.go             # kontrak: DocStatus, Document, Batch, BatchStatus, PrincipalClient, Repository
│   ├── errors.go            # sentinel error (ErrBatchNotFound, ErrDocumentNotFound, ...)
│   ├── service.go           # Service + 6 fungsi wajib + RecoverStuck/RunRecovery
│   ├── memory.go            # MemoryRepository (thread-safe)
│   ├── backoff.go           # ExponentialBackoff (equal jitter)
│   ├── http.go              # CallbackHandler (POST /callbacks)
│   ├── metrics.go           # counter atomic
│   └── *_test.go            # unit test, race test, benchmark
├── pgrepo/                  # Repository PostgreSQL (pgx v5) + integration test (build tag `integration`)
├── cmd/demo/                # demo end-to-end: Principal simulasi + callback HTTP asli
├── db/schema.sql            # skema + tambahan kolom/constraint/index beserta alasannya
├── db/queries.sql           # 8 query yang diminta + query pendukung
├── docs/answers.md          # esai: locking, transaction vs lock vs unique, recovery, EXPLAIN ANALYZE
├── hasil.md                 # laporan hasil verifikasi untuk pemeriksa
└── Makefile
```

## Cara menjalankan

Butuh Go 1.25+ (dikembangkan dengan Go 1.27).

```bash
go build ./...                          # kompilasi
go test -race ./...                     # unit test
go test -race -count=10 ./...           # syarat dokumen soal: 10x berturut-turut dengan race detector
go test -run '^$' -bench . ./docproc    # benchmark

# integration test PostgreSQL. Tanpa env, embedded PostgreSQL 16 diunduh otomatis (run pertama sekitar 1 menit)
go test -race -tags integration ./pgrepo/...
# atau ke PostgreSQL sendiri (database kosong/khusus test, tabel di-TRUNCATE):
DOCPROC_PG_DSN='postgres://user:pass@localhost:5432/docproc_test?sslmode=disable' \
  go test -race -tags integration ./pgrepo/...

# demo end-to-end (30 dokumen, 40% gagal, 30% callback dikirim dobel)
go run ./cmd/demo -docs 30 -fail-rate 0.4 -dup-rate 0.3
```

Atau pakai `make test`, `make race10`, `make bench`, `make integration`, `make demo`.

Contoh output demo (`-docs 30 -fail-rate 0.4`, seed default). Principal simulasi memakai seed tetap, jadi hasil
akhir selalu sama (21 SUCCESS, 9 FAILED setelah 3 attempt); jumlah round bisa 4 atau 5 karena backoff memakai
waktu nyata:

```text
round 1: IN_PROGRESS pending=0   processing=0   success=11  failed=19  (retryable 19) done=false
round 2: IN_PROGRESS pending=0   processing=0   success=16  failed=14  (retryable 14) done=false
round 3: IN_PROGRESS pending=0   processing=0   success=18  failed=12  (retryable 12) done=false
round 4: COMPLETED   pending=0   processing=0   success=21  failed=9   (retryable 0) done=true
```

## Pemakaian singkat

```go
repo := docproc.NewMemoryRepository()            // atau pgrepo.New(pgxpool)
svc := docproc.NewService(repo, principalClient,
    docproc.WithSubmitTimeout(10*time.Second),
    docproc.WithBackoff(docproc.ExponentialBackoff(time.Second, time.Minute, nil)),
    docproc.WithLogger(slog.Default()))

b, err := svc.CreateBatch(ctx, "BATCH-001", docs)
err = svc.ProcessBatch(ctx, "BATCH-001")         // maks 3 Submit bersamaan, global per Service
http.Handle("/callbacks", docproc.CallbackHandler(svc))
n, err := svc.RetryFailed(ctx, "BATCH-001")      // FAILED (attempt < 3) menjadi PENDING
st, err := svc.GetBatchStatus(ctx, "BATCH-001")  // Counts, State (PENDING/IN_PROGRESS/COMPLETED), Done
go svc.RunRecovery(ctx, time.Minute, 15*time.Minute) // PROCESSING > 15 menit menjadi FAILED (bisa di-retry)
```

`NewService(repo, client)` tetap sesuai kontrak; opsi bersifat variadic dan tidak wajib.

## Keputusan desain

### Concurrency

| Kebutuhan | Implementasi |
|---|---|
| Maks 3 request bersamaan, **global** | `Service.sem` = `chan struct{}` berkapasitas `MaxConcurrent`, milik Service. Semua `ProcessBatch`/`ProcessDocument` di Service yang sama berbagi semaphore ini. `ProcessBatch` menjalankan `min(3, n)` worker per panggilan. |
| Claim atomik | In-memory: satu `mu.Lock()` untuk cek + ubah (PENDING menjadi PROCESSING, attempt+1). PostgreSQL: `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED)`. |
| Tidak menahan lock saat I/O | Urutan: ambil slot semaphore, claim (lock dilepas), `Submit`, lalu tandai hasil (lock singkat). Mutex repository tidak pernah dipegang selama `Submit`. |
| Callback idempotent, juga paralel | In-memory: cek + simpan `callback_id` + transisi dalam satu lock. PostgreSQL: lock baris dokumen, `INSERT ... ON CONFLICT (callback_id) DO NOTHING RETURNING id`, lalu conditional UPDATE dalam satu transaksi. |
| Tanpa goroutine leak | `ProcessBatch` selalu `wg.Wait()` sebelum return; feeder berhenti saat `ctx.Done()`. Diverifikasi dengan `goleak`. |
| Tanpa global mutable | Semua state ada di `Service` / repository. RNG backoff milik closure dengan mutex sendiri. |

### State machine dan aturan transisi

```text
PENDING ──claim──▶ PROCESSING ──callback SUCCESS──▶ SUCCESS (terminal)
   ▲                  │  │
   │                  │  └──Submit error / timeout / callback FAILED / lease expired──▶ FAILED
   │                  └──batal sebelum Submit dipanggil (release)──▶ PENDING (attempt-1)
   └──────────── RetryFailed (attempt < 3, backoff lewat) ◀──────────────────────── FAILED
```

- **SUCCESS terminal**: claim mensyaratkan `status = PENDING`, semua update FAILED mensyaratkan
  `status = PROCESSING`, dan SUCCESS tidak pernah di-reset. ProcessBatch dan ProcessDocument melewati dokumen
  SUCCESS tanpa error.
- **Callback SUCCESS** mengubah PROCESSING atau FAILED menjadi SUCCESS (hasil dari Principal adalah kebenaran
  akhir, termasuk SUCCESS yang datang setelah submit timeout atau lease recovery). Pada PENDING, SUCCESS diterima
  hanya bila dokumen pernah dikirim (`attempt_count > 0`, kasus SUCCESS terlambat setelah RetryFailed), sehingga
  dokumen itu tidak dikirim ulang.
- **Callback FAILED** hanya mengubah PROCESSING menjadi FAILED. Pada SUCCESS/FAILED/PENDING, callback dicatat
  (`applied = false`) tetapi diabaikan (outcome `IGNORED`).
- **Callback duplikat** (`callback_id` sama) tidak mengubah apa pun dan tidak menambah record (outcome
  `DUPLICATE`, `HandleCallback` mengembalikan `nil`).
- **Guard attempt**: `MarkFailed`/`ReleaseClaim` mensyaratkan `attempt_count` sama dengan milik claim, jadi
  worker lama yang telat tidak bisa menimpa attempt yang lebih baru.

### Context, cancel, dan timeout

- Semua fungsi menerima `ctx` dan memeriksanya sebelum bekerja; repository PostgreSQL meneruskan `ctx` ke pgx.
- `ProcessBatch` yang dibatalkan mengembalikan error yang membungkus `context.Canceled` (atau
  `DeadlineExceeded`) dan tidak meninggalkan dokumen di PROCESSING:
  - belum di-claim: tetap PENDING, attempt tidak berubah;
  - sudah di-claim tetapi `Submit` belum dipanggil: claim dilepas (PROCESSING menjadi PENDING, attempt-1);
  - `Submit` sedang berjalan: dihitung sebagai 1 attempt dan menjadi FAILED (`LastError` membungkus
    `context.Canceled`), lalu bisa di-retry. Alasannya, request mungkin sudah sampai ke Principal; menghitungnya
    menjaga batas maksimal 3 kiriman.
  - Penulisan kompensasi itu memakai `context.WithoutCancel(ctx)` + timeout 5 detik, supaya tetap tercatat walau
    ctx pemanggil sudah batal.
- `WithSubmitTimeout(d)`: tiap `Submit` dibungkus `context.WithTimeout`. Timeout dihitung sebagai request gagal,
  sehingga dokumen menjadi FAILED dengan error yang membungkus `ErrSubmitFailed`, `ErrSubmitTimeout`, dan
  `context.DeadlineExceeded`.

### Error

Semua error dibungkus `%w` dengan konteks (batch_no / document id). Cocokkan dengan `errors.Is`:
`ErrInvalidInput`, `ErrInvalidCallback`, `ErrBatchNotFound`, `ErrBatchAlreadyExists`, `ErrDocumentNotFound`,
`ErrNotClaimable` (internal, menjadi skip), `ErrSubmitFailed`, `ErrSubmitTimeout`, `ErrLeaseExpired`.

`ProcessBatch` tidak mengembalikan error untuk Submit yang gagal (dokumen sudah FAILED dan akan di-retry). Yang
dikembalikan hanya ctx error atau error repository (`errors.Join`).

### HTTP callback (`POST /callbacks`)

Body: `{"callback_id":"...","document_id":"...","status":"SUCCESS|FAILED","message":"..."}`

| Kode | Arti |
|---|---|
| 200 | applied / ignored / duplicate: callback sudah tercatat, Principal **tidak perlu** retry |
| 400 | JSON rusak, field tidak dikenal, status bukan SUCCESS/FAILED, id kosong |
| 404 | `document_id` tidak ada |
| 405 / 413 / 415 | bukan POST / body > 64 KiB / Content-Type bukan JSON |
| 500 | gagal storage: Principal **boleh** retry (aman karena idempotent) |

Duplikat sengaja dijawab 200, bukan 409: bagi Principal, callback itu sudah sukses diterima, dan 4xx bisa memicu
retry tanpa henti atau alarm palsu.

### PostgreSQL dan ORM

`pgrepo` memakai pgx v5 dengan SQL eksplisit, **bukan ORM**. Alasannya: inti soal ini adalah
`FOR UPDATE SKIP LOCKED`, `INSERT ... ON CONFLICT DO NOTHING RETURNING`, conditional UPDATE dengan
`RowsAffected`, CTE, dan `FILTER (WHERE ...)`. Semua itu jadi lebih sulit dibaca dan diverifikasi bila lewat
query builder ORM (di GORM pun akhirnya memakai `clause.Locking` + raw SQL). SQL yang sama ada di
`db/queries.sql` dan setiap statement di file itu di-*prepare* terhadap PostgreSQL asli oleh
`TestQueriesFileIsValid`, sehingga dokumentasi dan kode tidak bisa diam-diam berbeda. Untuk proyek nyata,
pilihan berikutnya adalah `sqlc` (type-safe, tetap SQL murni), bukan ORM penuh.

Tambahan skema (detail di `db/schema.sql`):

| Tambahan | Alasan |
|---|---|
| `documents.locked_at` | lease untuk recovery PROCESSING macet |
| CHECK `attempt_count <= max_attempts` | percobaan ke-4 ditolak database walau aplikasi bug |
| CHECK `(status='PROCESSING') = (locked_at IS NOT NULL)` | invariant lease |
| `document_callbacks.message`, `applied` | audit: callback mana yang benar-benar mengubah status |
| UNIQUE INDEX `callback_id` | idempotency callback (global, karena callback_id unik per event) |
| CHECK status di `batches` dan `document_callbacks` | tolak nilai di luar enum |
| index `(batch_id, status, id)`, partial `(batch_id, id) WHERE status IN ('PENDING','FAILED')`, partial `(locked_at) WHERE status='PROCESSING'` | lihat penjelasan query #8 |

## Mengapa test tidak flaky

1. **Tidak ada `time.Sleep`.** Sinkronisasi memakai channel:
   - *Barrier*: mock `Submit` mengirim ke channel `entered` lalu menunggu `gate` ditutup. Test menunggu tepat 3
     sinyal `entered`, sehingga saat itu pasti tepat 3 goroutine parkir di dalam `Submit`. Assertion `inflight == 3`
     tidak bergantung pada scheduler. Goroutine ke-4 hanya bisa masuk bila semaphore rusak.
   - *Start gate*: `close(start)` melepas puluhan goroutine bersamaan untuk memaksa kontensi (claim dan callback
     ganda).
   - Pada test "tidak diproses 2x", pemenang claim ditahan di `Submit`, sehingga **semua** N-1 goroutine lain pasti
     selesai (skip) sebelum gate dibuka. Hasilnya deterministik, bukan "kemungkinan besar".
2. **Fake clock** (`WithClock`) untuk backoff dan lease: waktu dimajukan manual (`clock.Advance`), bukan menunggu.
3. **Mock deterministik**: hasil Submit/callback ditentukan dari (urutan dokumen, attempt), bukan random. Test
   campuran (#6) punya hasil akhir pasti (semua SUCCESS) walau interleaving-nya acak.
4. **Assertion pada invariant, bukan pada urutan.** Contoh: SUCCESS dan FAILED yang balapan harus berakhir
   SUCCESS apa pun urutannya.
5. **Timeout nyata hanya dua dan aman**: test submit timeout (20 ms) dan deadline ProcessBatch (30 ms) menunggu
   `ctx.Done()` di mock, bukan tidur. Assertion-nya benar berapa pun lamanya timer meleset (mis. di CI lambat).
6. **Goroutine leak** diperiksa dengan `goleak.VerifyNone(t, goleak.IgnoreCurrent())`, yang sudah me-retry
   internal sampai goroutine selesai, sehingga tidak ada hitungan `runtime.NumGoroutine()` yang rapuh.
7. Test yang memeriksa goroutine tidak memakai `t.Parallel()`, sehingga goroutine test lain tidak ikut terhitung.

Hasil terakhir: `go test -race -count=10 ./...` lulus; integration test `-count=5` lulus.

### Peta test ke 8 poin wajib

| # | Poin | Test |
|---|---|---|
| 1 | maks 3 concurrent | `TestConcurrencyLimit_SingleBatch` (20 dok), `TestConcurrencyLimit_GlobalAcrossBatches` (4 batch paralel) |
| 2 | retry sesuai batas | `TestRetryLimit` (Submit tepat 3x, percobaan ke-4 tidak pernah terjadi) |
| 3 | tidak diproses 2x | `TestProcessDocument_NoDoubleProcessing` (50 goroutine, 3 attempt) |
| 4 | callback duplikat | `TestHandleCallback_DuplicateSequential`, `_DuplicateParallel`, `_ReplayedFailedDoesNotFailNextAttempt` |
| 5 | FAILED terlambat | `TestHandleCallback_Transitions` (table-driven, 10 kasus), `_SuccessAndFailedRace` |
| 6 | tanpa race | `TestMixedConcurrentWorkload` (ProcessBatch + HandleCallback + RetryFailed + GetBatchStatus) |
| 7 | context cancel | `TestProcessBatch_ContextCancel` (+goleak), `_ContextDeadline`, `_AlreadyCancelled`, `TestProcessDocument_CancelBetweenClaimAndSubmitReleasesClaim` |
| 8 | SUCCESS tidak diulang | `TestSuccessIsNotReprocessed` |
| + | Submit timeout | `TestProcessDocument_SubmitTimeout` |
| + | benchmark | `BenchmarkProcessBatch`, `BenchmarkHandleCallbackParallel` |
| + | PostgreSQL | `pgrepo/integration_test.go`: SKIP LOCKED disjoint, claim paralel, callback paralel, CHECK attempt, lease recovery, validasi seluruh `queries.sql` |

## Asumsi

1. `batchNo` dan `DocumentNo` di-trim, wajib diisi, maks 64 karakter, dan `DocumentNo` unik dalam batch. Batch
   kosong ditolak (`ErrInvalidInput`).
2. Payload kosong disimpan sebagai `{}`; payload berisi harus JSON valid (kolom `JSONB`).
3. `CreateBatch` dengan `batchNo` yang sudah ada mengembalikan `ErrBatchAlreadyExists`, tidak mengembalikan batch
   lama. Bila isi dokumennya berbeda, diam-diam mengembalikan batch lama bisa menyesatkan.
4. ID dokumen/batch dibuat repository (in-memory: `doc-N`/`batch-N`; PostgreSQL: BIGSERIAL sebagai string).
5. `RetryFailed` hanya me-reset ke PENDING dan **tidak** langsung memproses (bagian "opsional" di kontrak).
   Pemanggil menjalankan `ProcessBatch` setelahnya, supaya kapasitas Principal dipakai secara eksplisit.
6. `callback_id` unik secara global (unik per event Principal), bukan per dokumen.
7. Batas concurrency berlaku per instance Service, sesuai soal. Multi-instance butuh limiter terdistribusi (lihat
   di bawah).
8. `batches.status` di database bersifat turunan; nilai otoritatif dihitung dari dokumen (`GetBatchStatus`).
   Query `r4_refresh_batch_status` tersedia bila kolom itu perlu disinkronkan.

## Hal yang akan diperbaiki bila ada waktu tambahan

Termasuk keterbatasan desain saat ini:

1. **Callback tanpa nomor attempt.** Callback FAILED dari attempt 1 yang tiba sangat terlambat, saat attempt 2
   sedang PROCESSING, akan menggagalkan attempt 2. Perbaikannya: kirim `request_id = <doc_id>-<attempt>` ke
   Principal sebagai idempotency key dan cocokkan di callback (kolom `documents.current_request_id`).
2. **Limiter global lintas instance**: semaphore sekarang per proses. Untuk N pod, gunakan token di Redis/DB
   (mis. tabel `principal_slots` + `SKIP LOCKED`) atau rate limiter terpusat.
3. **Polling reconciliation** ke Principal untuk dokumen PROCESSING yang mendekati lease, sebelum dikirim ulang.
4. **Outbox + relay** bila pengiriman dipicu event lain (detail di `docs/answers.md` C).
5. Metrics ke Prometheus (histogram latensi Submit, gauge in-flight) dan tracing OpenTelemetry; sekarang counter
   atomic + `slog`.
6. `ProcessBatch` untuk batch sangat besar: ambil ID PENDING per halaman (keyset), bukan satu snapshot.
7. Integration test memakai `testcontainers-go` bila CI punya Docker; sekarang embedded-postgres agar bisa jalan
   tanpa Docker.
8. Migrasi skema dengan tool (goose/atlas) dan `sqlc` untuk binding query yang type-safe.
