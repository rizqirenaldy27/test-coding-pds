package docproc

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// MemoryRepository is a thread-safe in-memory Repository.
//
// Every operation holds mu for its whole read-modify-write, which makes each
// method atomic (the in-memory equivalent of a transaction + row lock). The
// mutex is only held for map operations, never during I/O: the Service never
// calls the PrincipalClient while it holds a repository lock.
type MemoryRepository struct {
	mu sync.RWMutex

	seq       int64
	batches   map[string]*Batch    // batch ID -> batch (Documents left nil)
	batchByNo map[string]string    // batch_no -> batch ID (UNIQUE batch_no)
	docs      map[string]*Document // document ID -> document
	batchDocs map[string][]string  // batch ID -> document IDs in insertion order

	callbacks      map[string]CallbackRecord // callback ID -> record (UNIQUE callback_id)
	callbacksByDoc map[string][]string       // document ID -> callback IDs
}

var _ Repository = (*MemoryRepository)(nil)

// NewMemoryRepository returns an empty repository.
func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{
		batches:        make(map[string]*Batch),
		batchByNo:      make(map[string]string),
		docs:           make(map[string]*Document),
		batchDocs:      make(map[string][]string),
		callbacks:      make(map[string]CallbackRecord),
		callbacksByDoc: make(map[string][]string),
	}
}

func (r *MemoryRepository) nextID(prefix string) string {
	r.seq++
	return fmt.Sprintf("%s-%d", prefix, r.seq)
}

// copyDoc returns a deep copy so callers never share memory with the store.
func copyDoc(d *Document) Document {
	c := *d
	if d.Payload != nil {
		c.Payload = append([]byte(nil), d.Payload...)
	}
	return c
}

func (r *MemoryRepository) CreateBatch(ctx context.Context, batchNo string, docs []Document, now time.Time) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.batchByNo[batchNo]; exists {
		return nil, fmt.Errorf("batch_no %q: %w", batchNo, ErrBatchAlreadyExists)
	}

	batch := &Batch{ID: r.nextID("batch"), BatchNo: batchNo}
	out := &Batch{ID: batch.ID, BatchNo: batchNo, Documents: make([]Document, 0, len(docs))}
	ids := make([]string, 0, len(docs))
	for _, in := range docs {
		d := &Document{
			ID:         r.nextID("doc"),
			BatchID:    batch.ID,
			DocumentNo: in.DocumentNo,
			Payload:    append([]byte(nil), in.Payload...),
			Status:     StatusPending,
			UpdatedAt:  now,
		}
		r.docs[d.ID] = d
		ids = append(ids, d.ID)
		out.Documents = append(out.Documents, copyDoc(d))
	}
	r.batches[batch.ID] = batch
	r.batchByNo[batchNo] = batch.ID
	r.batchDocs[batch.ID] = ids
	return out, nil
}

func (r *MemoryRepository) GetBatchByNo(ctx context.Context, batchNo string) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.batchByNo[batchNo]
	if !ok {
		return nil, fmt.Errorf("batch_no %q: %w", batchNo, ErrBatchNotFound)
	}
	b := r.batches[id]
	return &Batch{ID: b.ID, BatchNo: b.BatchNo}, nil
}

func (r *MemoryRepository) ListDocuments(ctx context.Context, batchID string, status DocStatus) ([]Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids, ok := r.batchDocs[batchID]
	if !ok {
		return nil, fmt.Errorf("batch id %q: %w", batchID, ErrBatchNotFound)
	}
	out := make([]Document, 0, len(ids))
	for _, id := range ids {
		d := r.docs[id]
		if status == "" || d.Status == status {
			out = append(out, copyDoc(d))
		}
	}
	return out, nil
}

func (r *MemoryRepository) GetDocument(ctx context.Context, documentID string) (*Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.docs[documentID]
	if !ok {
		return nil, fmt.Errorf("document %q: %w", documentID, ErrDocumentNotFound)
	}
	c := copyDoc(d)
	return &c, nil
}

func (r *MemoryRepository) ClaimDocument(ctx context.Context, documentID string, now time.Time) (*Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.docs[documentID]
	if !ok {
		return nil, fmt.Errorf("document %q: %w", documentID, ErrDocumentNotFound)
	}
	if d.Status != StatusPending || d.AttemptCount >= MaxAttempts {
		return nil, fmt.Errorf("document %q is %s (attempt %d): %w", documentID, d.Status, d.AttemptCount, ErrNotClaimable)
	}
	d.Status = StatusProcessing
	d.AttemptCount++
	d.ClaimedAt = now
	d.UpdatedAt = now
	c := copyDoc(d)
	return &c, nil
}

// MarkFailed does not check ctx on purpose: it is a compensating write the
// Service performs with a detached context after a cancelled Submit.
func (r *MemoryRepository) MarkFailed(_ context.Context, documentID string, attempt int, cause error, now time.Time, backoff BackoffFunc) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.docs[documentID]
	if !ok {
		return false, fmt.Errorf("document %q: %w", documentID, ErrDocumentNotFound)
	}
	// Guard: only the attempt that owns the claim may fail it, and never a
	// SUCCESS document (status must still be PROCESSING).
	if d.Status != StatusProcessing || d.AttemptCount != attempt {
		return false, nil
	}
	d.Status = StatusFailed
	d.LastError = cause
	d.ClaimedAt = time.Time{}
	d.NextRetryAt = NextRetryAt(now, d.AttemptCount, backoff)
	d.UpdatedAt = now
	return true, nil
}

// ReleaseClaim does not check ctx for the same reason as MarkFailed.
func (r *MemoryRepository) ReleaseClaim(_ context.Context, documentID string, attempt int, now time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.docs[documentID]
	if !ok {
		return false, fmt.Errorf("document %q: %w", documentID, ErrDocumentNotFound)
	}
	if d.Status != StatusProcessing || d.AttemptCount != attempt {
		return false, nil
	}
	d.Status = StatusPending
	d.AttemptCount--
	d.ClaimedAt = time.Time{}
	d.UpdatedAt = now
	return true, nil
}

func (r *MemoryRepository) ApplyCallback(ctx context.Context, cb CallbackRequest, now time.Time, backoff BackoffFunc) (CallbackOutcome, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	// Idempotency: check-and-record under the same lock, so two goroutines
	// delivering the same CallbackID at the same time cannot both apply it.
	if _, seen := r.callbacks[cb.CallbackID]; seen {
		return CallbackDuplicate, nil
	}
	d, ok := r.docs[cb.DocumentID]
	if !ok {
		return "", fmt.Errorf("document %q: %w", cb.DocumentID, ErrDocumentNotFound)
	}

	applied := applyCallbackTransition(d, cb, now, backoff)
	r.callbacks[cb.CallbackID] = CallbackRecord{
		CallbackID: cb.CallbackID,
		DocumentID: cb.DocumentID,
		Status:     cb.Status,
		Message:    cb.Message,
		Applied:    applied,
		ReceivedAt: now,
	}
	r.callbacksByDoc[cb.DocumentID] = append(r.callbacksByDoc[cb.DocumentID], cb.CallbackID)
	if applied {
		return CallbackApplied, nil
	}
	return CallbackIgnored, nil
}

// applyCallbackTransition mutates d according to the state machine and
// reports whether the status changed. Callers must hold the lock.
//
//	SUCCESS: PROCESSING|FAILED -> SUCCESS, and PENDING -> SUCCESS only if the
//	         document was submitted before (attempt_count > 0, e.g. a late
//	         SUCCESS after RetryFailed). SUCCESS -> SUCCESS is a no-op.
//	FAILED:  PROCESSING -> FAILED only. Never overrides SUCCESS.
func applyCallbackTransition(d *Document, cb CallbackRequest, now time.Time, backoff BackoffFunc) bool {
	switch cb.Status {
	case StatusSuccess:
		if d.Status == StatusSuccess || (d.Status == StatusPending && d.AttemptCount == 0) {
			return false
		}
		d.Status = StatusSuccess
		d.LastError = nil
		d.ClaimedAt = time.Time{}
		d.NextRetryAt = time.Time{}
		d.UpdatedAt = now
		return true
	case StatusFailed:
		if d.Status != StatusProcessing {
			return false
		}
		d.Status = StatusFailed
		d.LastError = &PrincipalError{Message: cb.Message, CallbackID: cb.CallbackID}
		d.ClaimedAt = time.Time{}
		d.NextRetryAt = NextRetryAt(now, d.AttemptCount, backoff)
		d.UpdatedAt = now
		return true
	}
	return false
}

func (r *MemoryRepository) ResetRetryable(ctx context.Context, batchID string, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ids, ok := r.batchDocs[batchID]
	if !ok {
		return 0, fmt.Errorf("batch id %q: %w", batchID, ErrBatchNotFound)
	}
	n := 0
	for _, id := range ids {
		d := r.docs[id]
		if d.Status != StatusFailed || d.AttemptCount >= MaxAttempts {
			continue
		}
		if !d.NextRetryAt.IsZero() && d.NextRetryAt.After(now) {
			continue // still in backoff
		}
		d.Status = StatusPending
		d.NextRetryAt = time.Time{}
		d.UpdatedAt = now
		n++
	}
	return n, nil
}

func (r *MemoryRepository) CountByStatus(ctx context.Context, batchID string) (BatchCounts, error) {
	if err := ctx.Err(); err != nil {
		return BatchCounts{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids, ok := r.batchDocs[batchID]
	if !ok {
		return BatchCounts{}, fmt.Errorf("batch id %q: %w", batchID, ErrBatchNotFound)
	}
	bc := BatchCounts{Total: len(ids), Counts: make(map[DocStatus]int, 4)}
	for _, s := range AllStatuses() {
		bc.Counts[s] = 0
	}
	for _, id := range ids {
		d := r.docs[id]
		bc.Counts[d.Status]++
		if d.Status == StatusFailed && d.AttemptCount < MaxAttempts {
			bc.Retryable++
		}
		if d.AttemptCount > 0 || d.Status != StatusPending {
			bc.Started = true
		}
	}
	return bc, nil
}

func (r *MemoryRepository) RecoverExpiredLeases(ctx context.Context, leaseCutoff time.Time, cause error, now time.Time, backoff BackoffFunc) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, d := range r.docs {
		if d.Status != StatusProcessing || d.ClaimedAt.After(leaseCutoff) {
			continue
		}
		d.Status = StatusFailed
		d.LastError = cause
		d.ClaimedAt = time.Time{}
		d.NextRetryAt = NextRetryAt(now, d.AttemptCount, backoff)
		d.UpdatedAt = now
		n++
	}
	return n, nil
}

// Callbacks returns the stored callback records of a document in arrival
// order. It is not part of Repository; tests use it to assert that a
// duplicate callback was recorded only once.
func (r *MemoryRepository) Callbacks(documentID string) []CallbackRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := r.callbacksByDoc[documentID]
	out := make([]CallbackRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, r.callbacks[id])
	}
	return out
}
