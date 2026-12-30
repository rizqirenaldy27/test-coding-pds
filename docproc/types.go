// Package docproc processes bulk document batches that are submitted to an
// external Principal API, whose final result (SUCCESS / FAILED) arrives
// asynchronously through callbacks.
package docproc

import (
	"context"
	"time"
)

// DocStatus is the lifecycle status of a single document.
type DocStatus string

const (
	StatusPending    DocStatus = "PENDING"
	StatusProcessing DocStatus = "PROCESSING"
	StatusSuccess    DocStatus = "SUCCESS"
	StatusFailed     DocStatus = "FAILED"
)

// AllStatuses lists every document status in a stable order.
func AllStatuses() []DocStatus {
	return []DocStatus{StatusPending, StatusProcessing, StatusSuccess, StatusFailed}
}

// Valid reports whether s is one of the known statuses.
func (s DocStatus) Valid() bool {
	switch s {
	case StatusPending, StatusProcessing, StatusSuccess, StatusFailed:
		return true
	}
	return false
}

const (
	MaxAttempts   = 3 // 1 initial + 2 retries
	MaxConcurrent = 3 // maximum number of concurrent Principal submissions per Service
)

// BatchState is the overall progress of a batch, derived from its documents.
type BatchState string

const (
	BatchPending    BatchState = "PENDING"     // nothing has been attempted yet
	BatchInProgress BatchState = "IN_PROGRESS" // some work started, not done yet
	BatchCompleted  BatchState = "COMPLETED"   // no PENDING/PROCESSING and no retryable FAILED left
)

// Document is a single document inside a batch.
//
// ClaimedAt, NextRetryAt and UpdatedAt are additions to the contract: they
// support lease recovery (stuck PROCESSING documents) and retry backoff.
type Document struct {
	ID           string
	BatchID      string
	DocumentNo   string
	Payload      []byte
	Status       DocStatus
	AttemptCount int
	LastError    error

	ClaimedAt   time.Time // when the current PROCESSING lease started (zero if not PROCESSING)
	NextRetryAt time.Time // earliest time a FAILED document may be retried (zero = immediately)
	UpdatedAt   time.Time
}

// Batch groups documents that were created together.
type Batch struct {
	ID        string
	BatchNo   string
	Documents []Document
}

// BatchStatus summarises a batch.
type BatchStatus struct {
	BatchNo string
	Total   int
	Counts  map[DocStatus]int
	// Retryable is the number of FAILED documents that may still be retried.
	Retryable int
	// State is the derived batch progress (PENDING, IN_PROGRESS, COMPLETED).
	State BatchState
	// Done is true when there is no PENDING/PROCESSING document
	// and no FAILED document that may still be retried.
	Done bool
}

// CallbackRequest is a single callback event sent by the Principal.
type CallbackRequest struct {
	CallbackID string    // unique per Principal event (idempotency key)
	DocumentID string    //
	Status     DocStatus // SUCCESS or FAILED
	Message    string
}

// CallbackOutcome tells what HandleCallback did with a callback.
type CallbackOutcome string

const (
	// CallbackApplied: new callback, document status changed.
	CallbackApplied CallbackOutcome = "APPLIED"
	// CallbackIgnored: new callback, recorded, but the transition is not
	// allowed (e.g. late FAILED after SUCCESS). Document unchanged.
	CallbackIgnored CallbackOutcome = "IGNORED"
	// CallbackDuplicate: CallbackID was already processed. Nothing changed.
	CallbackDuplicate CallbackOutcome = "DUPLICATE"
)

// CallbackRecord is the stored trace of a processed callback.
type CallbackRecord struct {
	CallbackID string
	DocumentID string
	Status     DocStatus
	Message    string
	Applied    bool
	ReceivedAt time.Time
}

// BatchCounts is the raw aggregate a Repository returns for a batch.
type BatchCounts struct {
	Total     int
	Counts    map[DocStatus]int
	Retryable int  // FAILED with attempt_count < max attempts
	Started   bool // at least one document has been attempted
}

// BackoffFunc returns how long a document must wait before it may be retried
// after its attempt-th attempt failed. A nil BackoffFunc means "no wait".
type BackoffFunc func(attempt int) time.Duration

// PrincipalClient abstracts the Principal API (mocked in tests).
type PrincipalClient interface {
	// Submit sends a document. A nil error means the Principal ACCEPTED the
	// request (the final result arrives through a callback). An error means
	// the request failed.
	Submit(ctx context.Context, doc Document) error
}

// Repository abstracts storage. Every method that changes state must be
// atomic: the in-memory implementation uses a mutex, the PostgreSQL
// implementation uses transactions with row locks (FOR UPDATE SKIP LOCKED).
//
// Times are passed in by the Service so that tests can use a fake clock.
type Repository interface {
	// CreateBatch stores a batch and its documents with status PENDING.
	// Returns ErrBatchAlreadyExists if batchNo is already used.
	CreateBatch(ctx context.Context, batchNo string, docs []Document, now time.Time) (*Batch, error)

	// GetBatchByNo returns the batch (without documents) or ErrBatchNotFound.
	GetBatchByNo(ctx context.Context, batchNo string) (*Batch, error)

	// ListDocuments returns the documents of a batch ordered by ID.
	// When status is empty all documents are returned.
	ListDocuments(ctx context.Context, batchID string, status DocStatus) ([]Document, error)

	// GetDocument returns one document or ErrDocumentNotFound.
	GetDocument(ctx context.Context, documentID string) (*Document, error)

	// ClaimDocument atomically moves a PENDING document with
	// attempt_count < MaxAttempts to PROCESSING, increments attempt_count and
	// starts the lease. Returns ErrNotClaimable when the document is in any
	// other state (SUCCESS, PROCESSING by another worker, FAILED, exhausted),
	// ErrDocumentNotFound when it does not exist.
	ClaimDocument(ctx context.Context, documentID string, now time.Time) (*Document, error)

	// MarkFailed moves a PROCESSING document whose attempt_count equals
	// attempt to FAILED. It never touches a SUCCESS document. Returns false
	// when the guard did not match (nothing changed).
	MarkFailed(ctx context.Context, documentID string, attempt int, cause error, now time.Time, backoff BackoffFunc) (bool, error)

	// ReleaseClaim undoes a claim whose Submit was never called:
	// PROCESSING -> PENDING and attempt_count - 1 (guarded by attempt).
	ReleaseClaim(ctx context.Context, documentID string, attempt int, now time.Time) (bool, error)

	// ApplyCallback records the callback and applies the status transition in
	// one atomic step. A CallbackID that was already recorded returns
	// CallbackDuplicate and changes nothing.
	ApplyCallback(ctx context.Context, cb CallbackRequest, now time.Time, backoff BackoffFunc) (CallbackOutcome, error)

	// ResetRetryable moves FAILED documents of a batch with
	// attempt_count < MaxAttempts and NextRetryAt <= now back to PENDING.
	ResetRetryable(ctx context.Context, batchID string, now time.Time) (int, error)

	// CountByStatus aggregates the documents of a batch.
	CountByStatus(ctx context.Context, batchID string) (BatchCounts, error)

	// RecoverExpiredLeases moves PROCESSING documents whose lease started at
	// or before leaseCutoff to FAILED (so RetryFailed can pick them up).
	RecoverExpiredLeases(ctx context.Context, leaseCutoff time.Time, cause error, now time.Time, backoff BackoffFunc) (int, error)
}
