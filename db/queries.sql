-- =============================================================================
-- db/queries.sql (docproc)
--
-- * Input values are parameters ($1, $2, ...). Status values ('PENDING', ...)
--   are constants of the state machine, not input, so they stay literals
--   (this also lets the planner match the partial indexes).
-- * Every statement is preceded by "-- name: <id>". The integration test in
--   pgrepo/ prepares each named statement against a real PostgreSQL, so a
--   typo here fails the test suite. Statements marked [exec] are DDL and are
--   executed instead (they are idempotent).
-- * pgrepo/repo.go uses the same SQL, with $n instead of now() so tests can
--   use a fake clock.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. All documents of a batch_no, in a stable order, with the batch columns.
--    ORDER BY d.id: id is unique and monotonic, so the order never changes
--    between calls (created_at alone could tie).
-- -----------------------------------------------------------------------------
-- name: q1_documents_by_batch_no
SELECT b.id            AS batch_id,
       b.batch_no,
       b.status        AS batch_status,
       b.total_documents,
       b.created_at    AS batch_created_at,
       d.id            AS document_id,
       d.document_no,
       d.payload,
       d.status,
       d.attempt_count,
       d.max_attempts,
       d.last_error,
       d.next_retry_at,
       d.locked_at,
       d.created_at,
       d.updated_at
FROM batches b
JOIN documents d ON d.batch_id = b.id
WHERE b.batch_no = $1
ORDER BY d.id;

-- 1b. Same, paginated with keyset ($2 = last document id seen, 0 for the
--     first page; $3 = page size). Keyset stays fast on page 1000, OFFSET
--     does not.
-- name: q1b_documents_by_batch_no_page
SELECT b.batch_no, b.status AS batch_status, b.total_documents,
       d.id AS document_id, d.document_no, d.status, d.attempt_count, d.last_error
FROM batches b
JOIN documents d ON d.batch_id = b.id
WHERE b.batch_no = $1
  AND d.id > $2
ORDER BY d.id
LIMIT $3;


-- -----------------------------------------------------------------------------
-- 2. Number of documents per status, one row per batch, every status shown
--    even when 0. LEFT JOIN + count(d.id) also returns 0 for a batch without
--    documents. Keyset pagination over batches: $1 = last batch id seen
--    (0 for the first page), $2 = page size.
-- -----------------------------------------------------------------------------
-- name: q2_status_counts_per_batch
SELECT b.id,
       b.batch_no,
       b.total_documents,
       count(d.id)                                              AS total,
       count(d.id) FILTER (WHERE d.status = 'PENDING')          AS pending,
       count(d.id) FILTER (WHERE d.status = 'PROCESSING')       AS processing,
       count(d.id) FILTER (WHERE d.status = 'SUCCESS')          AS success,
       count(d.id) FILTER (WHERE d.status = 'FAILED')           AS failed,
       count(d.id) FILTER (WHERE d.status = 'FAILED'
                             AND d.attempt_count < d.max_attempts) AS failed_retryable
FROM batches b
LEFT JOIN documents d ON d.batch_id = b.id
WHERE b.id > $1
GROUP BY b.id
ORDER BY b.id
LIMIT $2;


-- -----------------------------------------------------------------------------
-- 3. Unfinished batches: at least one PENDING/PROCESSING document, or a FAILED
--    document that may still be retried. EXISTS stops at the first matching
--    document per batch, unlike a GROUP BY that counts all of them.
--    $1 = last batch id seen (0 first page), $2 = page size.
-- -----------------------------------------------------------------------------
-- name: q3_unfinished_batches
SELECT b.id, b.batch_no, b.status, b.total_documents, b.created_at
FROM batches b
WHERE b.id > $1
  AND EXISTS (
        SELECT 1
        FROM documents d
        WHERE d.batch_id = b.id
          AND (   d.status IN ('PENDING', 'PROCESSING')
               OR (d.status = 'FAILED' AND d.attempt_count < d.max_attempts)))
ORDER BY b.id
LIMIT $2;


-- -----------------------------------------------------------------------------
-- 4. FAILED documents that may be retried: attempt_count < max_attempts and,
--    when backoff is used, next_retry_at has passed. NULL next_retry_at means
--    "no backoff, retry now". $2 is "now" (pass now() from SQL, or the app
--    clock), the brief's "next_retry_at = now()" is written as "<=" because a
--    timestamp is practically never exactly equal to now().
-- -----------------------------------------------------------------------------
-- name: q4_retryable_failed_documents
SELECT d.id, d.batch_id, d.document_no, d.attempt_count, d.max_attempts,
       d.last_error, d.next_retry_at
FROM documents d
JOIN batches b ON b.id = d.batch_id
WHERE b.batch_no = $1
  AND d.status = 'FAILED'
  AND d.attempt_count < d.max_attempts
  AND (d.next_retry_at IS NULL OR d.next_retry_at <= $2)
ORDER BY d.id;

-- 4b. RetryFailed: the same predicate as an UPDATE (FAILED -> PENDING).
--     Exhausted documents (attempt_count = max_attempts) stay FAILED.
--     $1 = batch id, $2 = now.
-- name: q4b_reset_retryable
UPDATE documents
SET status = 'PENDING', next_retry_at = NULL, updated_at = $2
WHERE batch_id = $1
  AND status = 'FAILED'
  AND attempt_count < max_attempts
  AND (next_retry_at IS NULL OR next_retry_at <= $2);


-- -----------------------------------------------------------------------------
-- 5. Take and lock PENDING documents for a worker, mark them PROCESSING and
--    increment attempt_count, all in ONE statement (= one transaction).
--    * FOR UPDATE locks the selected rows until commit.
--    * SKIP LOCKED: a second worker running the same query does not wait for
--      the first one and does not get the same rows, it takes the next ones.
--    * attempt_count < max_attempts: a 4th attempt is impossible.
--    * locked_at starts the lease used by the recovery query (R3).
--    $1 = batch id, $2 = how many documents to take.
-- -----------------------------------------------------------------------------
-- name: q5_claim_pending_documents
WITH picked AS (
    SELECT d.id
    FROM documents d
    WHERE d.batch_id = $1
      AND d.status = 'PENDING'
      AND d.attempt_count < d.max_attempts
    ORDER BY d.id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE documents d
SET status        = 'PROCESSING',
    attempt_count = d.attempt_count + 1,
    locked_at     = now(),
    updated_at    = now()
FROM picked
WHERE d.id = picked.id
RETURNING d.id, d.batch_id, d.document_no, d.payload, d.attempt_count, d.locked_at;

-- 5b. Single-document variant used by ProcessDocument(documentID).
--     No row returned = not claimable (SUCCESS, PROCESSING by another worker,
--     FAILED, exhausted) or locked right now by another transaction.
-- name: q5b_claim_document_by_id
UPDATE documents d
SET status = 'PROCESSING', attempt_count = d.attempt_count + 1,
    locked_at = now(), updated_at = now()
WHERE d.id = (SELECT id
              FROM documents
              WHERE id = $1
                AND status = 'PENDING'
                AND attempt_count < max_attempts
              FOR UPDATE SKIP LOCKED)
  AND d.status = 'PENDING'
RETURNING d.id, d.attempt_count;


-- -----------------------------------------------------------------------------
-- 6. Duplicate callback prevention.
--    The unique index on callback_id is the real guarantee: it holds even when
--    two app instances receive the same callback at the same millisecond.
--    (ALTER TABLE ... ADD CONSTRAINT ... UNIQUE (callback_id) is equivalent;
--    the index form allows IF NOT EXISTS and CREATE INDEX CONCURRENTLY on a
--    live table.)
-- -----------------------------------------------------------------------------
-- name: q6_callback_unique_index [exec]
CREATE UNIQUE INDEX IF NOT EXISTS ux_document_callbacks_callback_id
    ON document_callbacks (callback_id);

-- 6b. Idempotent insert. How the app tells "new" from "duplicate":
--     * RETURNING gives one row (the new id)  -> NEW event, go on and apply it.
--     * RETURNING gives zero rows (pgx.ErrNoRows / sql.ErrNoRows)
--                                              -> DUPLICATE, answer 200 and
--                                                 do nothing else.
--     If another transaction inserted the same callback_id and has not
--     committed yet, this INSERT waits for it: on commit it returns zero rows,
--     on rollback it inserts. No error, no race window.
--     $1 document id, $2 callback id, $3 status, $4 message, $5 raw payload.
-- name: q6b_insert_callback_idempotent
INSERT INTO document_callbacks (document_id, callback_id, status, message, payload)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (callback_id) DO NOTHING
RETURNING id;


-- -----------------------------------------------------------------------------
-- 7. Full callback flow in ONE transaction; a late FAILED never overrides
--    SUCCESS. Run by pgrepo.ApplyCallback:
--
--      BEGIN;                                   -- READ COMMITTED is enough
--        q7a  lock the document row             -- serialises callbacks of a doc
--        q6b  insert callback                   -- 0 rows -> duplicate: COMMIT, stop
--        q7b  (SUCCESS) or q7c (FAILED)         -- conditional UPDATE
--        q7d  mark the callback applied         -- only if q7b/q7c updated 1 row
--      COMMIT;
--
--    Lock order is always documents -> document_callbacks, so two callbacks
--    never deadlock. If anything fails, ROLLBACK removes the callback row too,
--    and the Principal's retry is processed as new (correct, nothing was
--    applied).
-- -----------------------------------------------------------------------------
-- name: q7a_lock_document
SELECT id, status, attempt_count
FROM documents
WHERE id = $1
FOR UPDATE;

-- 7b. SUCCESS: PROCESSING/FAILED -> SUCCESS. SUCCESS stays as is (no-op).
--     PENDING -> SUCCESS only if it was submitted before (late SUCCESS after
--     RetryFailed); a never-submitted document cannot succeed.
-- name: q7b_apply_success
UPDATE documents
SET status = 'SUCCESS', last_error = NULL, locked_at = NULL,
    next_retry_at = NULL, updated_at = now()
WHERE id = $1
  AND status <> 'SUCCESS'
  AND (status <> 'PENDING' OR attempt_count > 0);

-- 7c. FAILED: only PROCESSING -> FAILED. "status = 'PROCESSING'" is stricter
--     than "status <> 'SUCCESS'": it also keeps a stale FAILED from touching
--     a document that is already FAILED or back in PENDING.
--     0 rows updated = late/stale callback: recorded (applied = false), ignored.
--     $2 = error text, $3 = next_retry_at (NULL = no backoff).
-- name: q7c_apply_failed
UPDATE documents
SET status = 'FAILED', last_error = $2, locked_at = NULL,
    next_retry_at = $3, updated_at = now()
WHERE id = $1
  AND status = 'PROCESSING';

-- name: q7d_mark_callback_applied
UPDATE document_callbacks SET applied = true WHERE id = $1;

-- 7e. The same flow as a single statement (one implicit transaction), useful
--     when the app cannot hold a transaction open. Returns is_new = false for
--     a duplicate and applied = true when the document changed. (It cannot
--     set document_callbacks.applied in the same statement.)
--     $1 doc id, $2 callback id, $3 status, $4 message, $5 payload,
--     $6 next_retry_at for FAILED.
-- name: q7e_callback_single_statement
WITH doc AS (
    SELECT id FROM documents WHERE id = $1 FOR UPDATE
), ins AS (
    INSERT INTO document_callbacks (document_id, callback_id, status, message, payload)
    SELECT doc.id, $2, $3::varchar, $4, $5 FROM doc
    ON CONFLICT (callback_id) DO NOTHING
    RETURNING id
), upd AS (
    UPDATE documents d
    SET status        = $3::varchar,
        last_error    = CASE WHEN $3::varchar = 'FAILED' THEN $4::text END,
        next_retry_at = CASE WHEN $3::varchar = 'FAILED' THEN $6::timestamptz END,
        locked_at     = NULL,
        updated_at    = now()
    FROM ins
    WHERE d.id = $1
      AND (   ($3::varchar = 'SUCCESS' AND d.status <> 'SUCCESS'
                                       AND (d.status <> 'PENDING' OR d.attempt_count > 0))
           OR ($3::varchar = 'FAILED'  AND d.status = 'PROCESSING'))
    RETURNING d.id
)
SELECT (SELECT id FROM ins)           AS callback_row_id,
       EXISTS (SELECT 1 FROM ins)     AS is_new,
       EXISTS (SELECT 1 FROM upd)     AS applied;


-- -----------------------------------------------------------------------------
-- 8. Index proposal for "documents of a batch by status" (also in schema.sql).
--
--    a) Composite (batch_id, status, id)
--       * batch_id first: every query filters on exactly one batch with "=",
--         and it is very selective (one batch out of many).
--       * status second: "= 'PENDING'" or "IN (...)" narrows inside the batch.
--         Status alone is a bad leading column: 4 values, low selectivity,
--         and it would mix all batches.
--       * id last: "WHERE batch_id = $1 AND status = $2 ORDER BY id" is read
--         in index order, no sort; keyset pagination (id > $n) works.
--       * The UNIQUE (batch_id, document_no) index already covers "batch_id
--         only" lookups, so no separate (batch_id) index is needed.
-- name: q8a_index_batch_status [exec]
CREATE INDEX IF NOT EXISTS ix_documents_batch_status_id
    ON documents (batch_id, status, id);

--    b) Partial index on the rows that still need work.
--       In steady state most rows are SUCCESS. A partial index only stores
--       PENDING/FAILED rows, so it is small, stays in cache, and the claim
--       (q5) and retry (q4) queries scan only a handful of entries. Rows
--       leave the index when they become PROCESSING/SUCCESS.
--       The query must repeat the predicate (status = 'PENDING' or
--       status = 'FAILED' with literals) for the planner to use it; that is
--       one reason the status values are literals, not parameters.
-- name: q8b_index_actionable_partial [exec]
CREATE INDEX IF NOT EXISTS ix_documents_actionable
    ON documents (batch_id, id)
    WHERE status IN ('PENDING', 'FAILED');

--    c) Lease recovery (R3) only looks at PROCESSING rows by age.
-- name: q8c_index_processing_lease [exec]
CREATE INDEX IF NOT EXISTS ix_documents_processing_locked_at
    ON documents (locked_at)
    WHERE status = 'PROCESSING';

--    Write cost trade-off:
--    * Every index is updated on INSERT and on every UPDATE that changes an
--      indexed column. A document changes status 2-6 times in its life
--      (PENDING -> PROCESSING -> FAILED -> PENDING -> ... -> SUCCESS), so
--      each extra index on "status" adds index writes and WAL on every step,
--      and status changes are not HOT updates (HOT needs no indexed column
--      to change).
--    * The partial indexes pay that cost only while the row is inside the
--      predicate; most rows are written into them once and removed once.
--    * Hence: one composite index for reads by batch+status, small partial
--      indexes for the hot worker paths, nothing on payload/last_error. On
--      very write-heavy systems, drop (a) and keep (b) if reporting can live
--      with a slower count, and create new indexes with
--      CREATE INDEX CONCURRENTLY to avoid blocking writes.
--    * Check with:
--        EXPLAIN (ANALYZE, BUFFERS) <q4/q5 with real parameters>;
--        SELECT * FROM pg_stat_user_indexes WHERE relname = 'documents';
--      (idx_scan = 0 after weeks means the index only costs writes.)


-- =============================================================================
-- Extra statements used by pgrepo
-- =============================================================================

-- R1. CreateBatch: idempotent on batch_no; 0 rows = batch already exists.
--     $1 batch_no, $2 number of documents.
-- name: r1_insert_batch
INSERT INTO batches (batch_no, total_documents)
VALUES ($1, $2)
ON CONFLICT (batch_no) DO NOTHING
RETURNING id;

-- R1b. All documents of the batch in one round trip, ids in input order.
--      $1 batch id, $2 text[] document numbers, $3 text[] JSON payloads.
-- name: r1b_insert_documents
INSERT INTO documents (batch_id, document_no, payload)
SELECT $1, d.no, d.payload::jsonb
FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS d(no, payload, ord)
ORDER BY d.ord
RETURNING id, document_no;

-- R2. Submit failed: PROCESSING -> FAILED, guarded by the attempt that owns
--     the claim. Never touches SUCCESS. $2 attempt, $3 error, $4 next_retry_at.
-- name: r2_mark_submit_failed
UPDATE documents
SET status = 'FAILED', last_error = $3, locked_at = NULL,
    next_retry_at = $4, updated_at = now()
WHERE id = $1 AND status = 'PROCESSING' AND attempt_count = $2;

-- R2b. Cancelled before Submit was called: undo the claim.
-- name: r2b_release_claim
UPDATE documents
SET status = 'PENDING', attempt_count = attempt_count - 1,
    locked_at = NULL, updated_at = now()
WHERE id = $1 AND status = 'PROCESSING' AND attempt_count = $2;

-- R3. Lease recovery: PROCESSING for longer than the lease ($1 = interval,
--     e.g. '15 minutes') -> FAILED so RetryFailed can retry it within the
--     attempt limit. SKIP LOCKED leaves alone rows a callback is updating.
-- name: r3_recover_expired_leases
WITH stuck AS (
    SELECT id
    FROM documents
    WHERE status = 'PROCESSING'
      AND locked_at <= now() - $1::interval
    ORDER BY locked_at
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE documents d
SET status = 'FAILED', last_error = 'processing lease expired',
    locked_at = NULL, updated_at = now()
FROM stuck
WHERE d.id = stuck.id
RETURNING d.id, d.attempt_count;

-- R4. Keep batches.status in sync (optional, e.g. after GetBatchStatus or by
--     a periodic job). Same "done" rule as GetBatchStatus. $1 batch id.
-- name: r4_refresh_batch_status
UPDATE batches b
SET status = CASE
        WHEN NOT EXISTS (SELECT 1 FROM documents d
                         WHERE d.batch_id = b.id
                           AND (d.status IN ('PENDING', 'PROCESSING')
                                OR (d.status = 'FAILED' AND d.attempt_count < d.max_attempts)))
            THEN 'COMPLETED'
        WHEN EXISTS (SELECT 1 FROM documents d
                     WHERE d.batch_id = b.id
                       AND (d.attempt_count > 0 OR d.status <> 'PENDING'))
            THEN 'IN_PROGRESS'
        ELSE 'PENDING'
    END,
    updated_at = now()
WHERE b.id = $1
RETURNING b.status;
