// Package pgrepo is a PostgreSQL implementation of docproc.Repository built
// on pgx v5. The SQL mirrors db/queries.sql.
//
// Atomicity strategy:
//   - claim: single UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED)
//   - every guarded transition: single UPDATE with the expected state in the
//     WHERE clause (optimistic guard, RowsAffected tells if it applied)
//   - callback: one transaction = lock document row, INSERT ... ON CONFLICT
//     DO NOTHING on callback_id, conditional UPDATE of the document
package pgrepo

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"docproc-service/docproc"
)

// DB is the subset of *pgxpool.Pool used by the repository.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

var _ DB = (*pgxpool.Pool)(nil)

// Repository implements docproc.Repository on PostgreSQL.
type Repository struct {
	db DB
}

var _ docproc.Repository = (*Repository)(nil)

// New returns a Repository using db (normally a *pgxpool.Pool).
func New(db DB) *Repository { return &Repository{db: db} }

const docColumns = `id, batch_id, document_no, payload, status, attempt_count,
	last_error, locked_at, next_retry_at, updated_at`

// parseID converts a docproc string ID to the BIGINT primary key. A value
// that is not a number cannot exist in the table.
func parseID(id string, notFound error) (int64, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("id %q: %w", id, notFound)
	}
	return n, nil
}

func formatID(n int64) string { return strconv.FormatInt(n, 10) }

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func errText(err error) *string {
	if err == nil {
		return nil
	}
	s := err.Error()
	return &s
}

func scanDoc(row pgx.Row) (*docproc.Document, error) {
	var (
		id, batchID int64
		d           docproc.Document
		status      string
		lastErr     *string
		lockedAt    *time.Time
		nextRetry   *time.Time
	)
	if err := row.Scan(&id, &batchID, &d.DocumentNo, &d.Payload, &status, &d.AttemptCount,
		&lastErr, &lockedAt, &nextRetry, &d.UpdatedAt); err != nil {
		return nil, err
	}
	d.ID = formatID(id)
	d.BatchID = formatID(batchID)
	d.Status = docproc.DocStatus(status)
	if lastErr != nil {
		d.LastError = errors.New(*lastErr)
	}
	if lockedAt != nil {
		d.ClaimedAt = *lockedAt
	}
	if nextRetry != nil {
		d.NextRetryAt = *nextRetry
	}
	return &d, nil
}

func (r *Repository) CreateBatch(ctx context.Context, batchNo string, docs []docproc.Document, now time.Time) (_ *docproc.Batch, err error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer rollback(ctx, tx, &err)

	// ON CONFLICT DO NOTHING + RETURNING: no row means batch_no exists. Also
	// correct under concurrency: the second inserter waits on the unique
	// index until the first commits, then gets no row.
	var batchID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO batches (batch_no, total_documents, created_at, updated_at)
		VALUES ($1, $2, $3, $3)
		ON CONFLICT (batch_no) DO NOTHING
		RETURNING id`, batchNo, len(docs), now).Scan(&batchID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("batch_no %q: %w", batchNo, docproc.ErrBatchAlreadyExists)
	}
	if err != nil {
		return nil, fmt.Errorf("insert batch: %w", err)
	}

	nos := make([]string, len(docs))
	payloads := make([]string, len(docs))
	for i, d := range docs {
		nos[i] = d.DocumentNo
		payloads[i] = string(d.Payload)
	}
	// One round trip for all documents; ORDER BY ord keeps ids in input order.
	rows, err := tx.Query(ctx, `
		INSERT INTO documents (batch_id, document_no, payload, created_at, updated_at)
		SELECT $1, d.no, d.payload::jsonb, $4, $4
		FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS d(no, payload, ord)
		ORDER BY d.ord
		RETURNING `+docColumns, batchID, nos, payloads, now)
	if err != nil {
		return nil, fmt.Errorf("insert documents: %w", err)
	}
	out, err := collectDocs(rows)
	if err != nil {
		return nil, fmt.Errorf("insert documents: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	sortDocs(out)
	return &docproc.Batch{ID: formatID(batchID), BatchNo: batchNo, Documents: out}, nil
}

func (r *Repository) GetBatchByNo(ctx context.Context, batchNo string) (*docproc.Batch, error) {
	var id int64
	err := r.db.QueryRow(ctx, `SELECT id FROM batches WHERE batch_no = $1`, batchNo).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("batch_no %q: %w", batchNo, docproc.ErrBatchNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("get batch: %w", err)
	}
	return &docproc.Batch{ID: formatID(id), BatchNo: batchNo}, nil
}

func (r *Repository) ListDocuments(ctx context.Context, batchID string, status docproc.DocStatus) ([]docproc.Document, error) {
	id, err := parseID(batchID, docproc.ErrBatchNotFound)
	if err != nil {
		return nil, err
	}
	rows, err := r.db.Query(ctx, `
		SELECT `+docColumns+`
		FROM documents
		WHERE batch_id = $1 AND ($2 = '' OR status = $2)
		ORDER BY id`, id, string(status))
	if err != nil {
		return nil, fmt.Errorf("list documents: %w", err)
	}
	docs, err := collectDocs(rows)
	if err != nil {
		return nil, fmt.Errorf("list documents: %w", err)
	}
	if len(docs) == 0 {
		if err := r.ensureBatch(ctx, id); err != nil {
			return nil, err
		}
	}
	return docs, nil
}

func (r *Repository) GetDocument(ctx context.Context, documentID string) (*docproc.Document, error) {
	id, err := parseID(documentID, docproc.ErrDocumentNotFound)
	if err != nil {
		return nil, err
	}
	d, err := scanDoc(r.db.QueryRow(ctx, `SELECT `+docColumns+` FROM documents WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("document %q: %w", documentID, docproc.ErrDocumentNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("get document: %w", err)
	}
	return d, nil
}

// ClaimDocument: queries.sql #5 (single-document variant). SKIP LOCKED makes
// a concurrent claimer give up immediately instead of waiting, and the outer
// WHERE re-checks the state on the locked row.
func (r *Repository) ClaimDocument(ctx context.Context, documentID string, now time.Time) (*docproc.Document, error) {
	id, err := parseID(documentID, docproc.ErrDocumentNotFound)
	if err != nil {
		return nil, err
	}
	d, err := scanDoc(r.db.QueryRow(ctx, `
		UPDATE documents d
		SET status        = 'PROCESSING',
		    attempt_count = d.attempt_count + 1,
		    locked_at     = $2,
		    updated_at    = $2
		WHERE d.id = (
		        SELECT id FROM documents
		        WHERE id = $1
		          AND status = 'PENDING'
		          AND attempt_count < max_attempts
		        FOR UPDATE SKIP LOCKED)
		  AND d.status = 'PENDING'
		RETURNING `+prefixed("d", docColumns), id, now))
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("claim document: %w", err)
	}
	// Nothing claimed: tell "does not exist" from "not claimable".
	var status string
	var attempts int
	err = r.db.QueryRow(ctx, `SELECT status, attempt_count FROM documents WHERE id = $1`, id).Scan(&status, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("document %q: %w", documentID, docproc.ErrDocumentNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("claim document: %w", err)
	}
	return nil, fmt.Errorf("document %q is %s (attempt %d): %w", documentID, status, attempts, docproc.ErrNotClaimable)
}

func (r *Repository) MarkFailed(ctx context.Context, documentID string, attempt int, cause error, now time.Time, backoff docproc.BackoffFunc) (bool, error) {
	id, err := parseID(documentID, docproc.ErrDocumentNotFound)
	if err != nil {
		return false, err
	}
	// Guard: still PROCESSING (never SUCCESS) and still the same attempt.
	tag, err := r.db.Exec(ctx, `
		UPDATE documents
		SET status = 'FAILED', last_error = $3, locked_at = NULL,
		    next_retry_at = $4, updated_at = $5
		WHERE id = $1 AND status = 'PROCESSING' AND attempt_count = $2`,
		id, attempt, errText(cause), nullTime(docproc.NextRetryAt(now, attempt, backoff)), now)
	if err != nil {
		return false, fmt.Errorf("mark failed: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Repository) ReleaseClaim(ctx context.Context, documentID string, attempt int, now time.Time) (bool, error) {
	id, err := parseID(documentID, docproc.ErrDocumentNotFound)
	if err != nil {
		return false, err
	}
	tag, err := r.db.Exec(ctx, `
		UPDATE documents
		SET status = 'PENDING', attempt_count = attempt_count - 1,
		    locked_at = NULL, updated_at = $3
		WHERE id = $1 AND status = 'PROCESSING' AND attempt_count = $2`, id, attempt, now)
	if err != nil {
		return false, fmt.Errorf("release claim: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ApplyCallback: queries.sql #6 + #7 in one transaction.
func (r *Repository) ApplyCallback(ctx context.Context, cb docproc.CallbackRequest, now time.Time, backoff docproc.BackoffFunc) (_ docproc.CallbackOutcome, err error) {
	docID, err := parseID(cb.DocumentID, docproc.ErrDocumentNotFound)
	if err != nil {
		return "", err
	}
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin: %w", err)
	}
	defer rollback(ctx, tx, &err)

	// 1. Lock the document row. Callbacks for the same document are
	//    serialised here, and the lock order (documents, then
	//    document_callbacks) is the same for every transaction: no deadlock.
	var attempt int
	err = tx.QueryRow(ctx, `SELECT attempt_count FROM documents WHERE id = $1 FOR UPDATE`, docID).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("document %q: %w", cb.DocumentID, docproc.ErrDocumentNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("lock document: %w", err)
	}

	// 2. Record the event. No row returned = callback_id already stored
	//    (duplicate): commit nothing else.
	payload, err := json.Marshal(map[string]string{
		"callback_id": cb.CallbackID, "document_id": cb.DocumentID,
		"status": string(cb.Status), "message": cb.Message,
	})
	if err != nil {
		return "", fmt.Errorf("encode callback payload: %w", err)
	}
	var cbRowID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO document_callbacks (document_id, callback_id, status, message, payload, received_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (callback_id) DO NOTHING
		RETURNING id`, docID, cb.CallbackID, string(cb.Status), cb.Message, payload, now).Scan(&cbRowID)
	if errors.Is(err, pgx.ErrNoRows) {
		if err = tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit: %w", err)
		}
		return docproc.CallbackDuplicate, nil
	}
	if err != nil {
		return "", fmt.Errorf("insert callback: %w", err)
	}

	// 3. Conditional transition. The WHERE clause is the state machine.
	var tag pgconn.CommandTag
	switch cb.Status {
	case docproc.StatusSuccess:
		tag, err = tx.Exec(ctx, `
			UPDATE documents
			SET status = 'SUCCESS', last_error = NULL, locked_at = NULL,
			    next_retry_at = NULL, updated_at = $2
			WHERE id = $1
			  AND status <> 'SUCCESS'
			  AND (status <> 'PENDING' OR attempt_count > 0)`, docID, now)
	case docproc.StatusFailed:
		msg := (&docproc.PrincipalError{CallbackID: cb.CallbackID, Message: cb.Message}).Error()
		tag, err = tx.Exec(ctx, `
			UPDATE documents
			SET status = 'FAILED', last_error = $2, locked_at = NULL,
			    next_retry_at = $3, updated_at = $4
			WHERE id = $1 AND status = 'PROCESSING'`,
			docID, msg, nullTime(docproc.NextRetryAt(now, attempt, backoff)), now)
	default:
		return "", fmt.Errorf("status %q: %w", cb.Status, docproc.ErrInvalidCallback)
	}
	if err != nil {
		return "", fmt.Errorf("update document: %w", err)
	}
	applied := tag.RowsAffected() == 1
	if applied {
		if _, err = tx.Exec(ctx, `UPDATE document_callbacks SET applied = true WHERE id = $1`, cbRowID); err != nil {
			return "", fmt.Errorf("mark callback applied: %w", err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit: %w", err)
	}
	if applied {
		return docproc.CallbackApplied, nil
	}
	return docproc.CallbackIgnored, nil
}

// ResetRetryable: queries.sql #4 turned into an UPDATE.
func (r *Repository) ResetRetryable(ctx context.Context, batchID string, now time.Time) (int, error) {
	id, err := parseID(batchID, docproc.ErrBatchNotFound)
	if err != nil {
		return 0, err
	}
	tag, err := r.db.Exec(ctx, `
		UPDATE documents
		SET status = 'PENDING', next_retry_at = NULL, updated_at = $2
		WHERE batch_id = $1
		  AND status = 'FAILED'
		  AND attempt_count < max_attempts
		  AND (next_retry_at IS NULL OR next_retry_at <= $2)`, id, now)
	if err != nil {
		return 0, fmt.Errorf("reset retryable: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// CountByStatus: queries.sql #2 for a single batch.
func (r *Repository) CountByStatus(ctx context.Context, batchID string) (docproc.BatchCounts, error) {
	id, err := parseID(batchID, docproc.ErrBatchNotFound)
	if err != nil {
		return docproc.BatchCounts{}, err
	}
	var (
		total, pending, processing, success, failed, retryable int
		started                                                *bool
	)
	err = r.db.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE status = 'PENDING'),
		       count(*) FILTER (WHERE status = 'PROCESSING'),
		       count(*) FILTER (WHERE status = 'SUCCESS'),
		       count(*) FILTER (WHERE status = 'FAILED'),
		       count(*) FILTER (WHERE status = 'FAILED' AND attempt_count < max_attempts),
		       bool_or(attempt_count > 0 OR status <> 'PENDING')
		FROM documents
		WHERE batch_id = $1`, id).Scan(&total, &pending, &processing, &success, &failed, &retryable, &started)
	if err != nil {
		return docproc.BatchCounts{}, fmt.Errorf("count by status: %w", err)
	}
	if total == 0 {
		if err := r.ensureBatch(ctx, id); err != nil {
			return docproc.BatchCounts{}, err
		}
	}
	return docproc.BatchCounts{
		Total: total,
		Counts: map[docproc.DocStatus]int{
			docproc.StatusPending:    pending,
			docproc.StatusProcessing: processing,
			docproc.StatusSuccess:    success,
			docproc.StatusFailed:     failed,
		},
		Retryable: retryable,
		Started:   started != nil && *started,
	}, nil
}

// RecoverExpiredLeases: queries.sql R3. Rows are locked with SKIP LOCKED so a
// row that a callback transaction is updating right now is left alone.
func (r *Repository) RecoverExpiredLeases(ctx context.Context, leaseCutoff time.Time, cause error, now time.Time, backoff docproc.BackoffFunc) (_ int, err error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer rollback(ctx, tx, &err)

	rows, err := tx.Query(ctx, `
		SELECT id, attempt_count FROM documents
		WHERE status = 'PROCESSING' AND locked_at <= $1
		ORDER BY locked_at
		FOR UPDATE SKIP LOCKED`, leaseCutoff)
	if err != nil {
		return 0, fmt.Errorf("select expired leases: %w", err)
	}
	var (
		ids     []int64
		retries []*time.Time
	)
	for rows.Next() {
		var id int64
		var attempt int
		if err = rows.Scan(&id, &attempt); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired lease: %w", err)
		}
		ids = append(ids, id)
		retries = append(retries, nullTime(docproc.NextRetryAt(now, attempt, backoff)))
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return 0, fmt.Errorf("select expired leases: %w", err)
	}
	if len(ids) == 0 {
		return 0, tx.Commit(ctx)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE documents d
		SET status = 'FAILED', last_error = $3, locked_at = NULL,
		    next_retry_at = u.next_retry_at, updated_at = $4
		FROM unnest($1::bigint[], $2::timestamptz[]) AS u(id, next_retry_at)
		WHERE d.id = u.id AND d.status = 'PROCESSING'`, ids, retries, errText(cause), now)
	if err != nil {
		return 0, fmt.Errorf("recover expired leases: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func (r *Repository) ensureBatch(ctx context.Context, id int64) error {
	var exists bool
	if err := r.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM batches WHERE id = $1)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("check batch: %w", err)
	}
	if !exists {
		return fmt.Errorf("batch id %d: %w", id, docproc.ErrBatchNotFound)
	}
	return nil
}

func collectDocs(rows pgx.Rows) ([]docproc.Document, error) {
	defer rows.Close()
	var out []docproc.Document
	for rows.Next() {
		d, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *d)
	}
	return out, rows.Err()
}

func sortDocs(docs []docproc.Document) {
	// ids are numeric strings: shorter is smaller, same length compares lexically.
	slices.SortFunc(docs, func(a, b docproc.Document) int {
		if c := cmp.Compare(len(a.ID), len(b.ID)); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
}

// prefixed qualifies a comma-separated column list with a table alias.
func prefixed(alias, cols string) string {
	out := make([]byte, 0, len(cols)+32)
	start := true
	for i := 0; i < len(cols); i++ {
		c := cols[i]
		if start && c != ' ' && c != '\n' && c != '\t' {
			out = append(out, alias...)
			out = append(out, '.')
			start = false
		}
		out = append(out, c)
		if c == ',' {
			start = true
		}
	}
	return string(out)
}

// rollback rolls the transaction back when the function returns an error.
func rollback(ctx context.Context, tx pgx.Tx, err *error) {
	if *err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}
}
