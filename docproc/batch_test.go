package docproc

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCreateBatch_Validation(t *testing.T) {
	tests := []struct {
		name    string
		batchNo string
		docs    []Document
		wantErr error
	}{
		{"ok", "B-1", makeDocs(3), nil},
		{"empty payload becomes {}", "B-2", []Document{{DocumentNo: "D1"}}, nil},
		{"empty batchNo", "  ", makeDocs(1), ErrInvalidInput},
		{"batchNo too long", strings.Repeat("x", 65), makeDocs(1), ErrInvalidInput},
		{"no documents", "B-3", nil, ErrInvalidInput},
		{"empty DocumentNo", "B-4", []Document{{DocumentNo: " "}}, ErrInvalidInput},
		{"duplicate DocumentNo", "B-5", []Document{{DocumentNo: "D1"}, {DocumentNo: "D1"}}, ErrInvalidInput},
		{"invalid JSON payload", "B-6", []Document{{DocumentNo: "D1", Payload: []byte("{oops")}}, ErrInvalidInput},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, _, _ := newTestService(t, newMockClient(acceptAll))
			b, err := svc.CreateBatch(context.Background(), tt.batchNo, tt.docs)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(b.Documents) != len(tt.docs) || b.ID == "" {
				t.Fatalf("batch = %+v", b)
			}
			for _, d := range b.Documents {
				if d.ID == "" || d.BatchID != b.ID || d.Status != StatusPending || d.AttemptCount != 0 || len(d.Payload) == 0 {
					t.Fatalf("document not initialised: %+v", d)
				}
			}
		})
	}
}

func TestCreateBatch_DuplicateBatchNo(t *testing.T) {
	svc, repo, _ := newTestService(t, newMockClient(acceptAll))
	ctx := context.Background()
	first := mustCreateBatch(t, svc, "B-UNIQUE", 2)

	if _, err := svc.CreateBatch(ctx, "B-UNIQUE", makeDocs(5)); !errors.Is(err, ErrBatchAlreadyExists) {
		t.Fatalf("second CreateBatch err = %v, want ErrBatchAlreadyExists", err)
	}
	docs, err := repo.ListDocuments(ctx, first.ID, "")
	if err != nil || len(docs) != 2 {
		t.Fatalf("original batch changed: %d docs, %v", len(docs), err)
	}
}

func TestCreateBatch_ConcurrentSameBatchNo(t *testing.T) {
	const goroutines = 32
	svc, _, _ := newTestService(t, newMockClient(acceptAll))
	start := make(chan struct{})
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		created  int
		conflict int
	)
	for range goroutines {
		wg.Go(func() {
			<-start
			_, err := svc.CreateBatch(context.Background(), "B-RACE", makeDocs(3))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				created++
			case errors.Is(err, ErrBatchAlreadyExists):
				conflict++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	if created != 1 || conflict != goroutines-1 {
		t.Fatalf("created=%d conflict=%d, want 1/%d", created, conflict, goroutines-1)
	}
}

func TestNotFoundErrors(t *testing.T) {
	svc, _, _ := newTestService(t, newMockClient(acceptAll))
	ctx := context.Background()

	if err := svc.ProcessBatch(ctx, "nope"); !errors.Is(err, ErrBatchNotFound) {
		t.Errorf("ProcessBatch err = %v", err)
	}
	if _, err := svc.RetryFailed(ctx, "nope"); !errors.Is(err, ErrBatchNotFound) {
		t.Errorf("RetryFailed err = %v", err)
	}
	if _, err := svc.GetBatchStatus(ctx, "nope"); !errors.Is(err, ErrBatchNotFound) {
		t.Errorf("GetBatchStatus err = %v", err)
	}
	if err := svc.ProcessDocument(ctx, "doc-404"); !errors.Is(err, ErrDocumentNotFound) {
		t.Errorf("ProcessDocument err = %v", err)
	}
	if err := svc.ProcessDocument(ctx, ""); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("ProcessDocument(\"\") err = %v", err)
	}
	err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "x", DocumentID: "doc-404", Status: StatusSuccess})
	if !errors.Is(err, ErrDocumentNotFound) {
		t.Errorf("HandleCallback err = %v", err)
	}
}

func TestHandleCallback_Validation(t *testing.T) {
	svc, _, _ := newTestService(t, newMockClient(acceptAll))
	b := mustCreateBatch(t, svc, "B-VAL", 1)
	id := b.Documents[0].ID
	tests := []struct {
		name string
		cb   CallbackRequest
	}{
		{"empty callback id", CallbackRequest{DocumentID: id, Status: StatusSuccess}},
		{"callback id too long", CallbackRequest{CallbackID: strings.Repeat("c", 129), DocumentID: id, Status: StatusSuccess}},
		{"empty document id", CallbackRequest{CallbackID: "c", Status: StatusSuccess}},
		{"status PENDING", CallbackRequest{CallbackID: "c", DocumentID: id, Status: StatusPending}},
		{"status PROCESSING", CallbackRequest{CallbackID: "c", DocumentID: id, Status: StatusProcessing}},
		{"unknown status", CallbackRequest{CallbackID: "c", DocumentID: id, Status: "DONE"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := svc.HandleCallback(context.Background(), tt.cb); !errors.Is(err, ErrInvalidCallback) {
				t.Fatalf("err = %v, want ErrInvalidCallback", err)
			}
		})
	}
}

func TestGetBatchStatus_Lifecycle(t *testing.T) {
	client := newMockClient(acceptAll)
	svc, _, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-STATUS", 4)
	ctx := context.Background()

	check := func(stage string, want BatchState, done bool, counts map[DocStatus]int) {
		t.Helper()
		st := mustStatus(t, svc, "B-STATUS")
		if st.State != want || st.Done != done || st.Total != 4 || st.BatchNo != "B-STATUS" {
			t.Fatalf("%s: status = %+v, want state=%s done=%v", stage, st, want, done)
		}
		if len(st.Counts) != 4 {
			t.Fatalf("%s: counts must contain all 4 statuses, got %v", stage, st.Counts)
		}
		for s, c := range counts {
			if st.Counts[s] != c {
				t.Fatalf("%s: counts = %v, want %v", stage, st.Counts, counts)
			}
		}
	}

	check("created", BatchPending, false, map[DocStatus]int{StatusPending: 4, StatusProcessing: 0, StatusSuccess: 0, StatusFailed: 0})

	if err := svc.ProcessBatch(ctx, "B-STATUS"); err != nil {
		t.Fatal(err)
	}
	check("submitted", BatchInProgress, false, map[DocStatus]int{StatusProcessing: 4})

	for i, d := range b.Documents {
		st := StatusSuccess
		if i == 3 {
			st = StatusFailed
		}
		if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "s-" + d.ID, DocumentID: d.ID, Status: st}); err != nil {
			t.Fatal(err)
		}
	}
	// One FAILED with attempts left: not done yet.
	check("one retryable failure", BatchInProgress, false, map[DocStatus]int{StatusSuccess: 3, StatusFailed: 1})

	last := b.Documents[3].ID
	for attempt := 2; attempt <= MaxAttempts; attempt++ {
		if _, err := svc.RetryFailed(ctx, "B-STATUS"); err != nil {
			t.Fatal(err)
		}
		if err := svc.ProcessBatch(ctx, "B-STATUS"); err != nil {
			t.Fatal(err)
		}
		if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "f-" + string(rune('0'+attempt)), DocumentID: last, Status: StatusFailed}); err != nil {
			t.Fatal(err)
		}
	}
	check("exhausted", BatchCompleted, true, map[DocStatus]int{StatusSuccess: 3, StatusFailed: 1})
}

func TestExponentialBackoff(t *testing.T) {
	base, maxDelay := 100*time.Millisecond, time.Second
	b := ExponentialBackoff(base, maxDelay, rand.New(rand.NewPCG(1, 2)))
	tests := []struct {
		attempt  int
		min, max time.Duration
	}{
		{0, 0, 0},
		{1, 50 * time.Millisecond, 100 * time.Millisecond},
		{2, 100 * time.Millisecond, 200 * time.Millisecond},
		{3, 200 * time.Millisecond, 400 * time.Millisecond},
		{5, 500 * time.Millisecond, time.Second}, // 1.6s capped at 1s
		{60, 500 * time.Millisecond, time.Second},
	}
	for _, tt := range tests {
		for range 200 {
			d := b(tt.attempt)
			if d < tt.min || d > tt.max {
				t.Fatalf("attempt %d: delay %s outside [%s, %s]", tt.attempt, d, tt.min, tt.max)
			}
		}
	}
	// No cap: keeps doubling.
	unbounded := ExponentialBackoff(time.Second, 0, rand.New(rand.NewPCG(3, 4)))
	if d := unbounded(4); d < 4*time.Second || d > 8*time.Second {
		t.Fatalf("uncapped attempt 4 delay %s outside [4s, 8s]", d)
	}
}

func TestRetryFailed_RespectsBackoff(t *testing.T) {
	client := newMockClient(failAll)
	backoff := func(attempt int) time.Duration { return time.Duration(attempt) * time.Minute }
	svc, repo, clock := newTestService(t, client, WithBackoff(backoff))
	b := mustCreateBatch(t, svc, "B-BACKOFF", 1)
	id := b.Documents[0].ID
	ctx := context.Background()

	if err := svc.ProcessBatch(ctx, "B-BACKOFF"); err != nil {
		t.Fatal(err)
	}
	d := mustDoc(t, repo, id)
	if want := clock.Now().Add(time.Minute); !d.NextRetryAt.Equal(want) {
		t.Fatalf("NextRetryAt = %s, want %s", d.NextRetryAt, want)
	}
	if n, _ := svc.RetryFailed(ctx, "B-BACKOFF"); n != 0 {
		t.Fatalf("retried during backoff: %d", n)
	}
	if st := mustStatus(t, svc, "B-BACKOFF"); st.Done {
		t.Fatal("batch must not be done while a retry is pending")
	}
	clock.Advance(59 * time.Second)
	if n, _ := svc.RetryFailed(ctx, "B-BACKOFF"); n != 0 {
		t.Fatalf("retried 1s too early: %d", n)
	}
	clock.Advance(time.Second)
	if n, _ := svc.RetryFailed(ctx, "B-BACKOFF"); n != 1 {
		t.Fatalf("not retried after backoff elapsed: %d", n)
	}
}

func TestRecoverStuck(t *testing.T) {
	client := newMockClient(acceptAll)
	svc, repo, clock := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-LEASE", 3)
	ctx := context.Background()
	const lease = 10 * time.Minute

	// Doc 0 claimed at T0, docs 1-2 claimed at T0+6m.
	if err := svc.ProcessDocument(ctx, b.Documents[0].ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(6 * time.Minute)
	for _, d := range b.Documents[1:] {
		if err := svc.ProcessDocument(ctx, d.ID); err != nil {
			t.Fatal(err)
		}
	}
	// Doc 2 gets its callback: no longer PROCESSING.
	if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "ok-2", DocumentID: b.Documents[2].ID, Status: StatusSuccess}); err != nil {
		t.Fatal(err)
	}

	clock.Advance(4 * time.Minute) // T0+10m: only doc 0 reached the lease
	n, err := svc.RecoverStuck(ctx, lease)
	if err != nil || n != 1 {
		t.Fatalf("RecoverStuck = %d, %v; want 1", n, err)
	}
	d0 := mustDoc(t, repo, b.Documents[0].ID)
	if d0.Status != StatusFailed || !errors.Is(d0.LastError, ErrLeaseExpired) {
		t.Fatalf("doc0 = %s / %v", d0.Status, d0.LastError)
	}
	if d1 := mustDoc(t, repo, b.Documents[1].ID); d1.Status != StatusProcessing {
		t.Fatalf("doc1 recovered too early: %s", d1.Status)
	}
	if d2 := mustDoc(t, repo, b.Documents[2].ID); d2.Status != StatusSuccess {
		t.Fatalf("SUCCESS doc touched by recovery: %s", d2.Status)
	}

	// A late SUCCESS callback for the recovered document still wins.
	if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "late-0", DocumentID: b.Documents[0].ID, Status: StatusSuccess}); err != nil {
		t.Fatal(err)
	}
	if d0 := mustDoc(t, repo, b.Documents[0].ID); d0.Status != StatusSuccess {
		t.Fatalf("late SUCCESS not applied: %s", d0.Status)
	}
	if _, err := svc.RecoverStuck(ctx, 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("lease 0 err = %v", err)
	}
}

// signalRecoverRepo reports each RecoverExpiredLeases call.
type signalRecoverRepo struct {
	*MemoryRepository
	called chan struct{}
}

func (r *signalRecoverRepo) RecoverExpiredLeases(ctx context.Context, cutoff time.Time, cause error, now time.Time, b BackoffFunc) (int, error) {
	n, err := r.MemoryRepository.RecoverExpiredLeases(ctx, cutoff, cause, now, b)
	select {
	case r.called <- struct{}{}:
	default:
	}
	return n, err
}

func TestRunRecovery_StopsOnCancel(t *testing.T) {
	repo := &signalRecoverRepo{MemoryRepository: NewMemoryRepository(), called: make(chan struct{}, 1)}
	svc := NewService(repo, newMockClient(acceptAll))
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- svc.RunRecovery(ctx, time.Hour, time.Minute) }()
	<-repo.called // the first pass runs immediately, no need to wait for the ticker
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("RunRecovery err = %v, want context.Canceled", err)
	}
	if err := svc.RunRecovery(context.Background(), 0, time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("interval 0 err = %v", err)
	}
}

func TestMemoryRepository_ReturnsCopies(t *testing.T) {
	svc, repo, _ := newTestService(t, newMockClient(acceptAll))
	b := mustCreateBatch(t, svc, "B-COPY", 1)
	id := b.Documents[0].ID
	d := mustDoc(t, repo, id)
	d.Payload[0] = 'X'
	d.Status = StatusSuccess
	if again := mustDoc(t, repo, id); again.Payload[0] == 'X' || again.Status != StatusPending {
		t.Fatal("repository leaked internal state")
	}
}
