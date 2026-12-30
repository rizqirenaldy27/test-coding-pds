package docproc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
)

const (
	maxBatchNoLen    = 64
	maxDocumentNoLen = 64
	maxCallbackIDLen = 128

	// cleanupTimeout bounds compensating writes (mark FAILED / release claim)
	// that run on a context detached from the caller's cancellation.
	cleanupTimeout = 5 * time.Second
)

// Option configures a Service.
type Option func(*Service)

// WithClock overrides the time source (tests use a fake clock).
func WithClock(now func() time.Time) Option {
	return func(s *Service) {
		if now != nil {
			s.now = now
		}
	}
}

// WithLogger sets a structured logger. Default: discard.
func WithLogger(l *slog.Logger) Option {
	return func(s *Service) {
		if l != nil {
			s.log = l
		}
	}
}

// WithSubmitTimeout bounds every PrincipalClient.Submit call. A timed-out
// Submit is a failed request: the document becomes FAILED with
// ErrSubmitTimeout. Zero (default) means no per-request timeout; the
// caller's context still applies.
func WithSubmitTimeout(d time.Duration) Option {
	return func(s *Service) { s.submitTimeout = d }
}

// WithBackoff sets the retry backoff. Default: nil (retry immediately).
func WithBackoff(b BackoffFunc) Option {
	return func(s *Service) { s.backoff = b }
}

// Service orchestrates batches. It is safe for concurrent use.
//
// Concurrency limit: sem is a buffered channel owned by the Service, so the
// MaxConcurrent limit is global across every ProcessBatch / ProcessDocument
// call on the same Service (one instance), not per call.
type Service struct {
	repo   Repository
	client PrincipalClient
	sem    chan struct{}

	now           func() time.Time
	log           *slog.Logger
	submitTimeout time.Duration
	backoff       BackoffFunc

	metrics metrics
}

// NewService builds a Service. repo and client are required.
func NewService(repo Repository, client PrincipalClient, opts ...Option) *Service {
	if repo == nil || client == nil {
		panic("docproc: NewService requires a non-nil Repository and PrincipalClient")
	}
	s := &Service{
		repo:   repo,
		client: client,
		sem:    make(chan struct{}, MaxConcurrent),
		now:    time.Now,
		log:    slog.New(slog.DiscardHandler),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Metrics returns a snapshot of the Service counters.
func (s *Service) Metrics() MetricsSnapshot { return s.metrics.snapshot() }

// CreateBatch stores a batch and its documents with status PENDING.
// batchNo must be unique; calling again with the same batchNo returns
// ErrBatchAlreadyExists and never creates a second batch (also under
// concurrent calls: the check-and-insert is atomic in the repository).
//
// Input documents only need DocumentNo and Payload; ID, BatchID, Status and
// AttemptCount are assigned by the repository. An empty Payload is stored as
// "{}"; a non-empty Payload must be valid JSON (it maps to a JSONB column).
func (s *Service) CreateBatch(ctx context.Context, batchNo string, docs []Document) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("create batch: %w", err)
	}
	batchNo = strings.TrimSpace(batchNo)
	clean, err := validateBatch(batchNo, docs)
	if err != nil {
		return nil, fmt.Errorf("create batch %q: %w", batchNo, err)
	}
	b, err := s.repo.CreateBatch(ctx, batchNo, clean, s.now())
	if err != nil {
		return nil, fmt.Errorf("create batch %q: %w", batchNo, err)
	}
	s.log.InfoContext(ctx, "batch created", "batch_no", batchNo, "batch_id", b.ID, "documents", len(b.Documents))
	return b, nil
}

func validateBatch(batchNo string, docs []Document) ([]Document, error) {
	if batchNo == "" {
		return nil, fmt.Errorf("%w: batchNo is empty", ErrInvalidInput)
	}
	if len(batchNo) > maxBatchNoLen {
		return nil, fmt.Errorf("%w: batchNo longer than %d", ErrInvalidInput, maxBatchNoLen)
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("%w: batch has no documents", ErrInvalidInput)
	}
	seen := make(map[string]struct{}, len(docs))
	clean := make([]Document, 0, len(docs))
	for i, d := range docs {
		no := strings.TrimSpace(d.DocumentNo)
		switch {
		case no == "":
			return nil, fmt.Errorf("%w: document[%d] has empty DocumentNo", ErrInvalidInput, i)
		case len(no) > maxDocumentNoLen:
			return nil, fmt.Errorf("%w: document[%d] DocumentNo longer than %d", ErrInvalidInput, i, maxDocumentNoLen)
		}
		if _, dup := seen[no]; dup {
			return nil, fmt.Errorf("%w: duplicate DocumentNo %q", ErrInvalidInput, no)
		}
		seen[no] = struct{}{}
		payload := d.Payload
		if len(payload) == 0 {
			payload = []byte("{}")
		} else if !json.Valid(payload) {
			return nil, fmt.Errorf("%w: document %q payload is not valid JSON", ErrInvalidInput, no)
		}
		clean = append(clean, Document{DocumentNo: no, Payload: payload})
	}
	return clean, nil
}

// ProcessBatch processes every PENDING document of the batch concurrently.
// At most MaxConcurrent Submit calls run at the same time across the whole
// Service. It stops early when ctx is cancelled and returns ctx.Err()
// (wrapped). It always waits for its workers before returning, so no
// goroutine outlives the call.
//
// A Submit failure is not an error of ProcessBatch: the document is recorded
// as FAILED and RetryFailed takes care of it. Repository errors are joined
// and returned.
func (s *Service) ProcessBatch(ctx context.Context, batchNo string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("process batch %q: %w", batchNo, err)
	}
	batch, err := s.repo.GetBatchByNo(ctx, batchNo)
	if err != nil {
		return fmt.Errorf("process batch %q: %w", batchNo, err)
	}
	pending, err := s.repo.ListDocuments(ctx, batch.ID, StatusPending)
	if err != nil {
		return fmt.Errorf("process batch %q: list pending: %w", batchNo, err)
	}
	if len(pending) == 0 {
		return nil
	}

	jobs := make(chan string)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	// Worker count per call is capped at MaxConcurrent: more workers would
	// only wait on the global semaphore.
	for range min(MaxConcurrent, len(pending)) {
		wg.Go(func() {
			for id := range jobs {
				err := s.ProcessDocument(ctx, id)
				if err == nil || errors.Is(err, ErrSubmitFailed) || ctx.Err() != nil {
					continue // non-fatal: recorded as FAILED, or we are stopping
				}
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}

feed:
	for _, d := range pending {
		select {
		case jobs <- d.ID:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if err := ctx.Err(); err != nil {
		s.log.WarnContext(ctx, "batch processing stopped", "batch_no", batchNo, "err", err)
		return fmt.Errorf("process batch %q: %w", batchNo, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("process batch %q: %w", batchNo, errors.Join(errs...))
	}
	return nil
}

// ProcessDocument claims and processes ONE document:
//   - claim atomically PENDING -> PROCESSING (attempt_count + 1)
//   - call PrincipalClient.Submit (no lock is held during the call)
//   - Submit error -> FAILED + LastError (unless the document is already
//     SUCCESS: the guarded update never touches it)
//
// A document that is SUCCESS, PROCESSING by another worker, FAILED or out of
// attempts is skipped and nil is returned.
//
// Returned errors: ErrSubmitFailed (document marked FAILED, possibly also
// ErrSubmitTimeout), ctx.Err() when cancelled, ErrDocumentNotFound, or a
// repository error.
func (s *Service) ProcessDocument(ctx context.Context, documentID string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("process document %q: %w", documentID, err)
	}
	if documentID == "" {
		return fmt.Errorf("process document: %w: empty document ID", ErrInvalidInput)
	}

	// Acquire a global slot BEFORE claiming, so a cancelled wait leaves the
	// document untouched in PENDING.
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("process document %q: %w", documentID, ctx.Err())
	}
	defer func() { <-s.sem }()

	doc, err := s.repo.ClaimDocument(ctx, documentID, s.now())
	if errors.Is(err, ErrNotClaimable) {
		s.metrics.claimsSkipped.Add(1)
		s.log.DebugContext(ctx, "document skipped", "document_id", documentID, "reason", err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("process document %q: claim: %w", documentID, err)
	}

	// Cancelled between claim and Submit: Submit never ran, so undo the claim.
	if err := ctx.Err(); err != nil {
		cctx, cancel := cleanupContext(ctx)
		defer cancel()
		if _, rerr := s.repo.ReleaseClaim(cctx, doc.ID, doc.AttemptCount, s.now()); rerr != nil {
			return fmt.Errorf("process document %q: %w", documentID, errors.Join(err, rerr))
		}
		s.metrics.claimsReleased.Add(1)
		return fmt.Errorf("process document %q: %w", documentID, err)
	}

	submitErr, timedOut := s.submit(ctx, *doc)
	if submitErr == nil {
		s.metrics.submitAccepted.Add(1)
		s.log.DebugContext(ctx, "document submitted", "document_id", doc.ID, "attempt", doc.AttemptCount)
		return nil
	}

	cause := submitErr
	if timedOut {
		s.metrics.submitTimeouts.Add(1)
		cause = fmt.Errorf("%w after %s: %w", ErrSubmitTimeout, s.submitTimeout, submitErr)
	}
	s.metrics.submitFailed.Add(1)

	// The request did go out (or at least was attempted), so the attempt
	// counts. Record FAILED on a detached context: even when the caller
	// cancelled, the document must not stay PROCESSING forever.
	cctx, cancel := cleanupContext(ctx)
	defer cancel()
	if _, merr := s.repo.MarkFailed(cctx, doc.ID, doc.AttemptCount, cause, s.now(), s.backoff); merr != nil {
		return fmt.Errorf("process document %q: mark failed: %w", documentID, errors.Join(cause, merr))
	}
	s.log.WarnContext(ctx, "document submit failed", "document_id", doc.ID, "attempt", doc.AttemptCount, "err", cause)

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("process document %q: %w", documentID, err)
	}
	return fmt.Errorf("process document %q attempt %d: %w: %w", documentID, doc.AttemptCount, ErrSubmitFailed, cause)
}

// submit calls the Principal with the optional per-request timeout and
// reports whether the failure was caused by that timeout (and not by the
// caller's own context).
func (s *Service) submit(ctx context.Context, doc Document) (err error, timedOut bool) {
	s.metrics.submitTotal.Add(1)
	sctx := ctx
	if s.submitTimeout > 0 {
		var cancel context.CancelFunc
		sctx, cancel = context.WithTimeout(ctx, s.submitTimeout)
		defer cancel()
	}
	err = s.client.Submit(sctx, doc)
	if err != nil && ctx.Err() == nil && errors.Is(sctx.Err(), context.DeadlineExceeded) {
		timedOut = true
	}
	return err, timedOut
}

func cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

// HandleCallback processes a Principal callback idempotently:
//   - a CallbackID that was already processed -> no-op (nil error)
//   - SUCCESS always moves PROCESSING/FAILED to SUCCESS
//   - FAILED moves only PROCESSING to FAILED; it never overrides SUCCESS
func (s *Service) HandleCallback(ctx context.Context, cb CallbackRequest) error {
	_, err := s.HandleCallbackOutcome(ctx, cb)
	return err
}

// HandleCallbackOutcome is HandleCallback that also reports what happened
// (applied, ignored or duplicate). The HTTP handler uses it.
func (s *Service) HandleCallbackOutcome(ctx context.Context, cb CallbackRequest) (CallbackOutcome, error) {
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("handle callback: %w", err)
	}
	cb.CallbackID = strings.TrimSpace(cb.CallbackID)
	cb.DocumentID = strings.TrimSpace(cb.DocumentID)
	if err := validateCallback(cb); err != nil {
		return "", fmt.Errorf("handle callback %q: %w", cb.CallbackID, err)
	}
	outcome, err := s.repo.ApplyCallback(ctx, cb, s.now(), s.backoff)
	if err != nil {
		return "", fmt.Errorf("handle callback %q: %w", cb.CallbackID, err)
	}
	switch outcome {
	case CallbackApplied:
		s.metrics.callbacksApplied.Add(1)
	case CallbackIgnored:
		s.metrics.callbacksIgnored.Add(1)
	case CallbackDuplicate:
		s.metrics.callbacksDuplicate.Add(1)
	}
	s.log.InfoContext(ctx, "callback handled", "callback_id", cb.CallbackID,
		"document_id", cb.DocumentID, "status", cb.Status, "outcome", outcome)
	return outcome, nil
}

func validateCallback(cb CallbackRequest) error {
	switch {
	case cb.CallbackID == "":
		return fmt.Errorf("%w: empty CallbackID", ErrInvalidCallback)
	case len(cb.CallbackID) > maxCallbackIDLen:
		return fmt.Errorf("%w: CallbackID longer than %d", ErrInvalidCallback, maxCallbackIDLen)
	case cb.DocumentID == "":
		return fmt.Errorf("%w: empty DocumentID", ErrInvalidCallback)
	case cb.Status != StatusSuccess && cb.Status != StatusFailed:
		return fmt.Errorf("%w: status must be SUCCESS or FAILED, got %q", ErrInvalidCallback, cb.Status)
	}
	return nil
}

// RetryFailed moves FAILED documents with attempt_count < MaxAttempts (and
// whose backoff, if any, has elapsed) back to PENDING and returns how many
// were reset. Documents that reached MaxAttempts stay FAILED. It does not
// process them: call ProcessBatch afterwards (keeps the two steps
// independently testable and lets the caller decide when to spend Principal
// capacity).
func (s *Service) RetryFailed(ctx context.Context, batchNo string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("retry failed %q: %w", batchNo, err)
	}
	batch, err := s.repo.GetBatchByNo(ctx, batchNo)
	if err != nil {
		return 0, fmt.Errorf("retry failed %q: %w", batchNo, err)
	}
	n, err := s.repo.ResetRetryable(ctx, batch.ID, s.now())
	if err != nil {
		return 0, fmt.Errorf("retry failed %q: %w", batchNo, err)
	}
	s.metrics.retriesScheduled.Add(int64(n))
	if n > 0 {
		s.log.InfoContext(ctx, "documents reset for retry", "batch_no", batchNo, "count", n)
	}
	return n, nil
}

// GetBatchStatus returns the number of documents per status (every status
// is present, including zeros) and the derived batch state.
func (s *Service) GetBatchStatus(ctx context.Context, batchNo string) (*BatchStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("get batch status %q: %w", batchNo, err)
	}
	batch, err := s.repo.GetBatchByNo(ctx, batchNo)
	if err != nil {
		return nil, fmt.Errorf("get batch status %q: %w", batchNo, err)
	}
	bc, err := s.repo.CountByStatus(ctx, batch.ID)
	if err != nil {
		return nil, fmt.Errorf("get batch status %q: %w", batchNo, err)
	}
	counts := make(map[DocStatus]int, 4)
	for _, st := range AllStatuses() {
		counts[st] = bc.Counts[st]
	}
	done := counts[StatusPending] == 0 && counts[StatusProcessing] == 0 && bc.Retryable == 0
	state := BatchInProgress
	switch {
	case done:
		state = BatchCompleted
	case !bc.Started:
		state = BatchPending
	}
	return &BatchStatus{
		BatchNo:   batch.BatchNo,
		Total:     bc.Total,
		Counts:    counts,
		Retryable: bc.Retryable,
		State:     state,
		Done:      done,
	}, nil
}

// RecoverStuck moves documents that stayed PROCESSING longer than
// leaseTimeout (no callback arrived, or the worker crashed) to FAILED with
// ErrLeaseExpired, so RetryFailed can retry them within the attempt limit.
// leaseTimeout must be longer than the submit timeout plus the expected
// callback latency, otherwise a healthy in-flight document may be recovered
// (the attempt guard in MarkFailed still keeps the state consistent).
func (s *Service) RecoverStuck(ctx context.Context, leaseTimeout time.Duration) (int, error) {
	if leaseTimeout <= 0 {
		return 0, fmt.Errorf("recover stuck: %w: lease timeout must be positive", ErrInvalidInput)
	}
	now := s.now()
	n, err := s.repo.RecoverExpiredLeases(ctx, now.Add(-leaseTimeout), ErrLeaseExpired, now, s.backoff)
	if err != nil {
		return 0, fmt.Errorf("recover stuck: %w", err)
	}
	s.metrics.leasesRecovered.Add(int64(n))
	if n > 0 {
		s.log.WarnContext(ctx, "recovered documents with expired lease", "count", n, "lease", leaseTimeout)
	}
	return n, nil
}

// RunRecovery calls RecoverStuck immediately and then every interval until
// ctx is done. It returns ctx.Err() (wrapped) on shutdown.
func (s *Service) RunRecovery(ctx context.Context, interval, leaseTimeout time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("run recovery: %w: interval must be positive", ErrInvalidInput)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := s.RecoverStuck(ctx, leaseTimeout); err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "lease recovery failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("run recovery: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
