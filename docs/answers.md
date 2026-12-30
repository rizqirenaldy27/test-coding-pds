# Database Transaction & Performance: Jawaban Esai

Semua contoh memakai tabel dari `db/schema.sql` dan query dari `db/queries.sql`.
Nama query (mis. `q5_claim_pending_documents`) merujuk ke marker `-- name:` di file itu.

---

## A. Risiko SELECT lalu UPDATE tanpa locking

### Race condition yang terjadi

Worker yang naif menulis dua statement terpisah:

```sql
-- langkah 1
SELECT id, payload FROM documents
WHERE batch_id = 7 AND status = 'PENDING'
ORDER BY id LIMIT 1;                         -- dapat id = 1001

-- (aplikasi memanggil Principal di sini)

-- langkah 2
UPDATE documents SET status = 'PROCESSING', attempt_count = attempt_count + 1
WHERE id = 1001;
```

Dengan dua worker (W1, W2) dan isolation default PostgreSQL (READ COMMITTED):

| Waktu | W1                                   | W2                                   |
|-------|--------------------------------------|--------------------------------------|
| t1    | `SELECT ... PENDING` dapat 1001      |                                      |
| t2    |                                      | `SELECT ... PENDING` dapat 1001 juga |
| t3    | `POST /submit` dokumen 1001          |                                      |
| t4    |                                      | `POST /submit` dokumen 1001          |
| t5    | `UPDATE ... id = 1001` (attempt = 1) |                                      |
| t6    |                                      | `UPDATE ... id = 1001` (attempt = 2) |

`SELECT` biasa tidak mengunci apa pun, jadi keduanya melihat baris yang sama sebagai PENDING.
Pada t6 `UPDATE` W2 tetap berhasil karena `WHERE id = 1001` tidak memeriksa status.

### Dampak ke Principal

- **Dokumen dikirim dua kali.** Contohnya faktur INV-2026-00042 senilai Rp 5.250.000 diterima dua kali oleh
  Principal. Bila Principal tidak punya deduplikasi, tagihan tercatat ganda.
- **Dua callback untuk satu dokumen** (dua `callback_id` berbeda). Bila satu SUCCESS dan satu FAILED, hasil
  akhir bergantung pada urutan tiba.
- **`attempt_count` salah.** Satu percobaan logis tercatat 2, sehingga dokumen kehabisan jatah retry lebih cepat
  (batas 3 tercapai setelah 2 percobaan nyata).
- **Kuota/rate limit Principal** terpakai dua kali.

Jika `attempt_count` dihitung di aplikasi (`SET attempt_count = 1` dari nilai yang dibaca), hasilnya *lost update*:
dua percobaan tetapi tercatat 1, sehingga dokumen bisa dikirim lebih dari 3 kali.

### Mitigasi (dipakai di desain ini)

1. **Claim atomik dalam satu statement + `FOR UPDATE SKIP LOCKED`** (`q5_claim_pending_documents`,
   `q5b_claim_document_by_id`). Baris dipilih dan dikunci dalam statement yang sama, lalu diubah ke PROCESSING.
   W2 yang datang bersamaan melewati baris yang sudah dikunci W1 dan mengambil dokumen berikutnya, bukan menunggu.
   Test `TestQ5ClaimSkipLockedDisjoint` membuktikan dua worker mendapat himpunan dokumen yang tidak beririsan.
2. **Conditional update (optimistic guard).** Status lama ditulis di WHERE:
   `UPDATE ... SET status='PROCESSING' WHERE id=$1 AND status='PENDING'`. Hanya satu worker yang mendapat
   `RowsAffected = 1`; worker lain mendapat 0 dan melewati dokumen itu. Cara ini juga dipakai untuk semua transisi
   lain (`r2_mark_submit_failed` memeriksa `status='PROCESSING' AND attempt_count=$2`).
3. **Claim dulu, baru panggil Principal.** Urutannya PENDING menjadi PROCESSING (commit), lalu `Submit`. Lock
   tidak ditahan selama I/O jaringan; status PROCESSING itulah yang mencegah worker lain mengambilnya.
4. **Idempotency key ke Principal** (lihat C) sebagai pertahanan lapis kedua bila pengiriman ganda tetap terjadi.

Alternatif lain: `SERIALIZABLE` isolation (transaksi kedua gagal dengan serialization error dan harus di-retry)
atau advisory lock per dokumen. Keduanya lebih mahal atau lebih rumit daripada SKIP LOCKED untuk pola antrean.

---

## B. Transaction vs row-level lock vs unique constraint

| Mekanisme | Masalah yang diselesaikan | Kapan tidak cukup |
|---|---|---|
| **Transaction** | *Atomicity*: beberapa perubahan jadi satu (semua atau tidak sama sekali). Insert callback + update dokumen tidak boleh terjadi separuh. | Transaksi saja **tidak mencegah** race. Pada READ COMMITTED, dua transaksi bisa sama-sama `SELECT` PENDING lalu `UPDATE` (skenario A tetap terjadi walau dibungkus `BEGIN/COMMIT`). Transaksi juga tidak bisa mencakup panggilan HTTP ke Principal. |
| **Row-level lock** (`SELECT ... FOR UPDATE [SKIP LOCKED]`) | *Mutual exclusion* pada baris yang **sudah ada**: satu writer per dokumen pada satu waktu, sehingga claim dan transisi tidak bertabrakan. | Tidak bisa mengunci baris yang **belum ada**. Dua callback dengan `callback_id` sama yang belum pernah tersimpan tidak punya baris untuk dikunci. Lock juga hilang saat commit atau koneksi putus, jadi tidak menjaga apa pun setelah transaksi selesai. Menahan lock selama I/O memicu antrean dan deadlock. |
| **Unique constraint** | *Invariant permanen*: nilai tertentu hanya ada sekali (`batch_no`, `callback_id`, `(batch_id, document_no)`), dijamin database di semua instance aplikasi, termasuk untuk baris baru. | Hanya menjawab "duplikat atau bukan". Tidak mengatur urutan transisi status dan tidak mencegah SUCCESS ditimpa FAILED (callback FAILED yang terlambat punya `callback_id` berbeda, jadi lolos constraint). |

### Kombinasi dalam desain ini

Alur callback (`pgrepo.ApplyCallback`, `q7*`) memakai ketiganya sekaligus:

```text
BEGIN                                         -- transaction: semua atau tidak sama sekali
  SELECT ... FROM documents WHERE id=$1
    FOR UPDATE                                -- row lock: callback dokumen yang sama antre
  INSERT INTO document_callbacks ...
    ON CONFLICT (callback_id) DO NOTHING      -- unique: duplikat mengembalikan 0 baris, berhenti
    RETURNING id
  UPDATE documents SET status='FAILED'
    WHERE id=$1 AND status='PROCESSING'       -- conditional update: FAILED tidak menimpa SUCCESS
  UPDATE document_callbacks SET applied=true  -- audit
COMMIT
```

- Callback sama dikirim 2x bersamaan: transaksi kedua menunggu lock dokumen; setelah yang pertama commit,
  `INSERT` kedua terkena unique index dan mengembalikan 0 baris, sehingga dianggap duplikat dan tidak ada efek.
  Bila transaksi pertama rollback, yang kedua berhasil insert dan memprosesnya, jadi tidak ada callback hilang.
- Jika `UPDATE documents` gagal, `ROLLBACK` ikut membatalkan baris callback. Retry dari Principal diproses
  sebagai callback baru (benar, karena belum ada yang diterapkan).
- Urutan lock selalu `documents` lalu `document_callbacks`, sehingga tidak ada deadlock antar-callback.
- Claim worker: row lock (`SKIP LOCKED`) + conditional update + CHECK `attempt_count <= max_attempts`,
  sehingga percobaan ke-4 ditolak database walau ada bug di aplikasi (diuji di `TestPG_RetryLimitAndBackoff`).
- `CreateBatch`: unique `batch_no` + `ON CONFLICT DO NOTHING RETURNING id`, sehingga panggilan ulang (juga paralel)
  tidak membuat batch ganda.

Versi in-memory memakai padanannya: `sync.Mutex` memegang seluruh read-modify-write (setara transaksi + lock),
dan map `callback_id` dicek dan ditulis dalam lock yang sama (setara unique constraint).

---

## C. Recovery: request ke Principal berhasil, update database gagal

### Skenario konkret

1. Worker meng-claim dokumen 1001 (PROCESSING, attempt 1, `locked_at = 10:00`). Claim sudah commit.
2. `Submit` ke Principal berhasil (HTTP 202).
3. Worker crash, deploy me-restart pod, atau koneksi DB putus **sebelum** sempat mencatat apa pun.

Atau varian kebalikannya: Principal sudah menerima, tetapi respons hilang (timeout), sehingga aplikasi menganggapnya
gagal dan menandai FAILED, padahal Principal sedang memproses.

Pada desain ini status PROCESSING ditulis **sebelum** `Submit`, jadi kasus 3 tidak menghasilkan dokumen "PENDING
yang sebenarnya sudah terkirim". Dokumen berada di PROCESSING dengan dua kemungkinan: callback akan datang, atau
tidak pernah datang.

### 1. Dokumen terjebak di PROCESSING: lease timeout (`locked_at`)

- `locked_at` diisi saat claim, dan CHECK `documents_lease_check` memastikan PROCESSING selalu punya lease.
- Job recovery (`Service.RunRecovery`, query `r3_recover_expired_leases`) berjalan berkala:
  dokumen `PROCESSING` dengan `locked_at <= now() - lease` diubah ke FAILED dengan `last_error = 'processing lease
  expired'`, lalu `RetryFailed` mengirim ulang selama `attempt_count < max_attempts`.
- `FOR UPDATE SKIP LOCKED` di query recovery memastikan baris yang sedang di-update callback tidak disentuh.
- Lease harus lebih panjang dari `submit timeout + latensi callback normal` (mis. timeout 30 dtk, callback
  biasanya < 2 menit, lease 15 menit). Bila terlalu pendek, dokumen sehat ikut di-recover. Guard
  `attempt_count = $2` di `MarkFailed` tetap menjaga state konsisten: worker lama yang telat tidak bisa menimpa
  attempt baru.
- Callback SUCCESS yang datang terlambat setelah recovery tetap diterima (FAILED menjadi SUCCESS diizinkan), jadi
  dokumen yang sebenarnya sukses tidak hilang (diuji di `TestRecoverStuck`).

### 2. Idempotency key / request_id ke Principal

Recovery berarti **mengirim ulang**, sehingga Principal bisa menerima dokumen yang sama dua kali. Penangkalnya
adalah idempotency key yang stabil:

- `Idempotency-Key: <document_id>` membuat Principal menyimpan hasil per key dan mengembalikan hasil yang sama
  untuk request ulang, tanpa memproses dua kali.
- Bila perlu membedakan percobaan (agar callback bisa dicocokkan ke attempt), kirim `request_id =
  <document_id>-<attempt_count>` dan minta Principal mengembalikannya di callback. Callback dengan attempt lama
  lalu diabaikan. Ini juga menutup celah yang tersisa di desain sekarang: callback FAILED dari attempt 1 yang
  terlambat tiba saat attempt 2 PROCESSING akan menggagalkan attempt 2 (lihat README "Keterbatasan").
- Tanpa dukungan idempotency dari Principal, sisi kita hanya bisa menjamin *at-least-once*.

### 3. Reconciliation

- **Menunggu callback** adalah jalur utama dan paling murah.
- **Polling status** (`GET /documents/{request_id}` di Principal, bila tersedia) untuk dokumen PROCESSING yang
  mendekati lease. Hasilnya diterapkan lewat jalur yang sama dengan callback (`ApplyCallback` dengan
  `callback_id = 'poll-<request_id>'`), sehingga aturan idempotency dan "FAILED tidak menimpa SUCCESS" tetap
  berlaku. Polling sebaiknya dilakukan **sebelum** lease recovery mengirim ulang, untuk menghindari kiriman ganda.
- **Rekonsiliasi harian**: bandingkan laporan Principal (daftar dokumen yang diterima) dengan tabel `documents`.
  Perbedaan (Principal bilang sukses, kita FAILED atau PROCESSING) dikoreksi lewat callback sintetis.

### 4. Pola outbox (bila relevan)

Masalah *dual write* (DB + HTTP tidak bisa satu transaksi) bisa dipindah ke satu sisi:

```text
BEGIN
  UPDATE documents SET status='PROCESSING' ... WHERE id=$1 AND status='PENDING'
  INSERT INTO outbox (aggregate_id, type, payload, created_at)
         VALUES ($1, 'submit_document', ..., now())
COMMIT
-- relay terpisah: SELECT ... FROM outbox ... FOR UPDATE SKIP LOCKED
-- kirim ke Principal (dengan Idempotency-Key) lalu tandai outbox sent_at
```

Perubahan status dan "niat mengirim" tercatat atomik; relay mengirim dengan retry sampai berhasil. Outbox
relevan bila pengiriman dipicu event bisnis lain (mis. batch disetujui) atau bila ada beberapa consumer. Untuk
alur sekarang, tabel `documents` sendiri sudah berfungsi seperti outbox (PENDING = belum dikirim, `locked_at` =
lease relay), jadi tabel outbox terpisah belum diperlukan.

### Jaminan yang realistis

- **Exactly-once end-to-end tidak mungkin** dijamin hanya dari sisi kita, karena selalu ada jendela antara
  "Principal menerima" dan "kita mencatat" (two generals problem).
- Yang bisa dijamin: **at-least-once delivery** (lease + retry, dokumen tidak pernah hilang) ditambah
  **efek idempotent** (idempotency key di Principal, `callback_id` unik di kita, conditional update). Hasilnya
  *effectively-once*: dokumen mungkin terkirim lebih dari sekali, tetapi efek bisnisnya hanya sekali.
- Batas atas pengiriman tetap 3 per dokumen (CHECK constraint), kecuali dokumen di-reset manual.

---

## D. Menganalisis query lambat dengan EXPLAIN ANALYZE

### Contoh

Query retry (`q4_retryable_failed_documents`) lambat di tabel 20 juta dokumen:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT d.id FROM documents d JOIN batches b ON b.id = d.batch_id
WHERE b.batch_no = 'BATCH-2026-0042' AND d.status = 'FAILED'
  AND d.attempt_count < d.max_attempts
  AND (d.next_retry_at IS NULL OR d.next_retry_at <= now());
```

Output sebelum index (diringkas; **angka ilustratif** untuk menjelaskan cara membaca, bukan hasil benchmark):

```text
Hash Join  (cost=8.30..512340.10 rows=3 width=8) (actual time=2.1..1843.7 rows=1250 loops=1)
  Hash Cond: (d.batch_id = b.id)
  Buffers: shared hit=1204 read=228931
  ->  Seq Scan on documents d  (cost=0.00..498221.00 rows=40210 width=16)
                               (actual time=0.03..1790.2 rows=401877 loops=1)
        Filter: ((attempt_count < max_attempts) AND (status = 'FAILED') AND ...)
        Rows Removed by Filter: 19598123
  ->  Hash  (actual rows=1 loops=1)
        ->  Index Scan using batches_batch_no_key on batches b ...
Planning Time: 0.4 ms
Execution Time: 1844.9 ms
```

### Cara membaca

- **Node dibaca dari dalam ke luar.** Node paling menjorok dieksekusi lebih dulu. Waktu `actual time=a..b`
  berarti a = baris pertama, b = baris terakhir, dalam milidetik **per loop**.
- **Seq Scan vs Index Scan.** `Seq Scan` membaca seluruh tabel. Ini wajar untuk tabel kecil atau bila sebagian
  besar baris dibutuhkan; di sini masalah karena `Rows Removed by Filter: 19.598.123` demi 401 ribu baris.
  `Index Scan` membaca index lalu heap; `Index Only Scan` cukup dari index (cek `Heap Fetches`); `Bitmap Heap Scan`
  menggabungkan banyak entry index dulu, baik untuk selektivitas menengah.
- **Estimated vs actual rows.** `rows=40210` (estimasi) vs `actual rows=401877`, meleset 10x. Join akhirnya
  `rows=3` vs `1250`, meleset 400x. Estimasi yang meleset jauh membuat planner memilih join atau scan yang salah
  (mis. Nested Loop yang diperkirakan 3 iterasi ternyata 1250).
- **loops.** Waktu dan rows ditampilkan per loop. Pada `Nested Loop`, inner node dengan `actual time=0.05
  rows=1 loops=50000` berarti total sekitar 2,5 detik, bukan 0,05 ms.
- **Buffers** (`EXPLAIN (ANALYZE, BUFFERS)`): `shared hit` = halaman dari cache PostgreSQL, `read` = dari
  disk/OS cache. `read=228931` sekitar 1,8 GB I/O (8 KB per halaman); inilah biaya utamanya. `temp read/written`
  berarti sort atau hash tumpah ke disk.

### Tanda-tanda masalah

- **Statistik usang**: estimasi meleset jauh setelah bulk insert batch besar; `pg_stat_user_tables.last_analyze`
  atau `last_autoanalyze` sudah lama. Distribusi status juga berubah cepat (PENDING menjadi SUCCESS).
- **Filter tanpa index**: `Seq Scan` + `Rows Removed by Filter` besar, atau `Index Scan` yang hanya memakai
  `batch_id` lalu membuang banyak baris lewat `Filter:` (kolom lain tidak ada di index).
- **Sort di disk**: `Sort Method: external merge  Disk: 51200kB` (work_mem kurang) atau `Hash` dengan
  `Batches: 16` (lebih dari 1 berarti tumpah ke disk).
- Nested Loop dengan `loops` besar akibat estimasi terlalu kecil, `Heap Fetches` tinggi pada Index Only Scan
  (visibility map belum diperbarui VACUUM), dan `Planning Time` besar pada query yang sangat sering dipanggil.

### Langkah perbaikan

1. **ANALYZE** dulu karena paling murah: `ANALYZE documents;`. Untuk kolom yang distribusinya miring:
   `ALTER TABLE documents ALTER COLUMN status SET STATISTICS 1000;`. Untuk korelasi antar-kolom (batch_id,
   status): `CREATE STATISTICS st_doc_batch_status (dependencies, mcv) ON batch_id, status FROM documents;`.
   Tabel yang sering berubah status bisa diberi autovacuum/autoanalyze yang lebih agresif
   (`autovacuum_analyze_scale_factor = 0.02`).
2. **Index yang sesuai pola query**: `ix_documents_batch_status_id (batch_id, status, id)` dan partial index
   `ix_documents_actionable ... WHERE status IN ('PENDING','FAILED')`. Buat di production dengan
   `CREATE INDEX CONCURRENTLY` agar tidak memblok write. Hasil setelahnya:

   ```text
   Nested Loop  (actual time=0.05..1.9 rows=1250 loops=1)
     Buffers: shared hit=64
     ->  Index Scan using batches_batch_no_key on batches b (actual rows=1 loops=1)
     ->  Index Scan using ix_documents_actionable on documents d (actual rows=1250 loops=1)
           Index Cond: (batch_id = b.id)
           Filter: ((status = 'FAILED') AND (attempt_count < max_attempts) AND ...)
   Execution Time: 2.3 ms
   ```

3. **Tulis ulang query**: `EXISTS` sebagai pengganti `COUNT(*) > 0` atau `IN (SELECT ...)` yang besar
   (`q3_unfinished_batches`); keyset pagination (`id > $n ORDER BY id LIMIT`) sebagai pengganti `OFFSET` besar;
   predikat sargable (`next_retry_at <= $1`, bukan `date(next_retry_at) = ...` atau fungsi pada kolom); ulangi
   predikat partial index secara literal agar planner bisa memakainya; pecah `OR` yang membuat index tidak terpakai
   menjadi `UNION ALL` bila perlu.
4. Menaikkan `work_mem` **per sesi** atau per query (`SET LOCAL work_mem = '64MB'`) untuk sort/hash yang tumpah,
   bukan secara global.

### Risiko EXPLAIN ANALYZE pada UPDATE/DELETE di production

`EXPLAIN ANALYZE` **benar-benar mengeksekusi** statement-nya. `EXPLAIN ANALYZE UPDATE documents SET status =
'PENDING' WHERE ...` betul-betul mengubah data, mengambil row lock (memblok worker dan callback), memicu trigger,
dan menulis WAL/replikasi.

Cara aman:

```sql
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '1s';
EXPLAIN (ANALYZE, BUFFERS) UPDATE documents SET ... WHERE ...;
ROLLBACK;  -- data kembali
```

Walau di-ROLLBACK, risikonya tetap ada: lock tetap diambil selama eksekusi, dead tuple tetap tercipta (bloat,
kerja VACUUM tambahan), sequence (`nextval`) tidak ikut rollback, dan efek di luar database (trigger yang
memanggil `pg_notify`/FDW) bisa sudah terjadi. Alternatifnya: `EXPLAIN` tanpa `ANALYZE` (hanya rencana, tidak
eksekusi); ubah menjadi `SELECT` dengan WHERE yang sama untuk mengukur bagian pencarian barisnya; atau jalankan di
replica/staging hasil restore snapshot production dengan statistik yang sama. Aktifkan `auto_explain`
(`log_min_duration`) untuk menangkap plan query lambat tanpa menjalankannya ulang.
