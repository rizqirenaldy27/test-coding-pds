package docproc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// ---------------------------------------------------------------------------
// #1 At most MaxConcurrent (3) Submit calls in flight, globally.
// ---------------------------------------------------------------------------

func TestConcurrencyLimit_SingleBatch(t *testing.T) {
	const n = 20
	entered := make(chan string, n) // buffered: senders never block after the gate opens
	gate := make(chan struct{})
	client := newMockClient(func(ctx context.Context, doc Document) error {
		entered <- doc.ID
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	svc, _, _ := newTestService(t, client)
	mustCreateBatch(t, svc, "B-CONC", n)

	errCh := make(chan error, 1)
	go func() { errCh <- svc.ProcessBatch(context.Background(), "B-CONC") }()

	// Barrier: wait until three workers are parked inside Submit. Because the
	// gate is closed they cannot leave, so in-flight is exactly 3 now and a
	// 4th can only enter if the semaphore is broken.
	for range MaxConcurrent {
		<-entered
	}
	if got := client.inflight.Load(); got != MaxConcurrent {
		t.Fatalf("in-flight at barrier = %d, want %d", got, MaxConcurrent)
	}
	close(gate)

	if err := <-errCh; err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if got := client.maxInflight.Load(); got != MaxConcurrent {
		t.Fatalf("maxInFlight = %d, want exactly %d", got, MaxConcurrent)
	}
	if got := client.total.Load(); got != n {
		t.Fatalf("Submit calls = %d, want %d", got, n)
	}
}

func TestConcurrencyLimit_GlobalAcrossBatches(t *testing.T) {
	const batches, perBatch = 4, 10
	entered := make(chan string, batches*perBatch)
	gate := make(chan struct{})
	client := newMockClient(func(ctx context.Context, doc Document) error {
		entered <- doc.ID
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	svc, _, _ := newTestService(t, client)

	var wg sync.WaitGroup
	errs := make(chan error, batches)
	for i := range batches {
		batchNo := fmt.Sprintf("B-GLOBAL-%d", i)
		mustCreateBatch(t, svc, batchNo, perBatch)
		wg.Go(func() { errs <- svc.ProcessBatch(context.Background(), batchNo) })
	}

	// 4 ProcessBatch calls run 12 workers, but only 3 may be inside Submit.
	for range MaxConcurrent {
		<-entered
	}
	if got := client.inflight.Load(); got != MaxConcurrent {
		t.Fatalf("in-flight at barrier = %d, want %d", got, MaxConcurrent)
	}
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("ProcessBatch: %v", err)
		}
	}
	if got := client.maxInflight.Load(); got != MaxConcurrent {
		t.Fatalf("maxInFlight = %d, want %d (limit must be global per Service)", got, MaxConcurrent)
	}
	if got := client.total.Load(); got != batches*perBatch {
		t.Fatalf("Submit calls = %d, want %d", got, batches*perBatch)
	}
}

// ---------------------------------------------------------------------------
// #2 Retry limit: exactly MaxAttempts Submit calls per document, never a 4th.
// ---------------------------------------------------------------------------

func TestRetryLimit(t *testing.T) {
	const n = 5
	client := newMockClient(failAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-RETRY", n)
	ctx := context.Background()

	wantReset := []int{n, n, 0, 0, 0} // after attempts 1 and 2 everything is retryable; after 3 nothing
	for round, want := range wantReset {
		if err := svc.ProcessBatch(ctx, "B-RETRY"); err != nil {
			t.Fatalf("round %d ProcessBatch: %v", round, err)
		}
		got, err := svc.RetryFailed(ctx, "B-RETRY")
		if err != nil {
			t.Fatalf("round %d RetryFailed: %v", round, err)
		}
		if got != want {
			t.Fatalf("round %d RetryFailed reset %d, want %d", round, got, want)
		}
	}

	for _, d := range b.Documents {
		if c := client.callsFor(d.ID); c != MaxAttempts {
			t.Errorf("doc %s: Submit called %d times, want %d", d.ID, c, MaxAttempts)
		}
		got := mustDoc(t, repo, d.ID)
		if got.Status != StatusFailed || got.AttemptCount != MaxAttempts {
			t.Errorf("doc %s: status=%s attempt=%d, want FAILED/%d", d.ID, got.Status, got.AttemptCount, MaxAttempts)
		}
		if got.LastError == nil {
			t.Errorf("doc %s: LastError is nil", d.ID)
		}
		// Calling ProcessDocument directly must not produce a 4th attempt.
		if err := svc.ProcessDocument(ctx, d.ID); err != nil {
			t.Errorf("ProcessDocument on exhausted doc: %v", err)
		}
		if c := client.callsFor(d.ID); c != MaxAttempts {
			t.Errorf("doc %s: 4th attempt happened (%d calls)", d.ID, c)
		}
	}

	st := mustStatus(t, svc, "B-RETRY")
	if !st.Done || st.State != BatchCompleted || st.Counts[StatusFailed] != n || st.Retryable != 0 {
		t.Fatalf("status = %+v, want COMPLETED with %d FAILED and 0 retryable", st, n)
	}
}

// ---------------------------------------------------------------------------
// #3 A document is never processed twice by different workers.
// ---------------------------------------------------------------------------

func TestProcessDocument_NoDoubleProcessing(t *testing.T) {
	const goroutines = 50
	client := newMockClient(nil)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-DUP", 1)
	id := b.Documents[0].ID
	ctx := context.Background()

	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		gate := make(chan struct{})
		g := gate
		client.setBehaviour(func(ctx context.Context, _ Document) error {
			select {
			case <-g:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

		start := make(chan struct{})
		results := make(chan error, goroutines)
		for range goroutines {
			go func() {
				<-start
				results <- svc.ProcessDocument(ctx, id)
			}()
		}
		close(start)

		// The winner is parked in Submit (gate closed) holding the document
		// in PROCESSING, so the other goroutines-1 calls must all return
		// (skipped) before we open the gate.
		for range goroutines - 1 {
			if err := <-results; err != nil {
				t.Fatalf("attempt %d: skipped ProcessDocument returned %v", attempt, err)
			}
		}
		close(gate)
		if err := <-results; err != nil {
			t.Fatalf("attempt %d: winner returned %v", attempt, err)
		}

		if c := client.callsFor(id); c != attempt {
			t.Fatalf("attempt %d: Submit called %d times in total, want %d (once per attempt)", attempt, c, attempt)
		}
		d := mustDoc(t, repo, id)
		if d.Status != StatusProcessing || d.AttemptCount != attempt {
			t.Fatalf("attempt %d: doc status=%s attempt=%d", attempt, d.Status, d.AttemptCount)
		}

		// Fail it through a callback and reset it for the next attempt.
		if err := svc.HandleCallback(ctx, CallbackRequest{
			CallbackID: fmt.Sprintf("cb-fail-%d", attempt), DocumentID: id, Status: StatusFailed, Message: "rejected",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.RetryFailed(ctx, "B-DUP"); err != nil {
			t.Fatal(err)
		}
	}
	if got := svc.Metrics().ClaimsSkipped; got != int64(MaxAttempts*(goroutines-1)) {
		t.Fatalf("ClaimsSkipped = %d, want %d", got, MaxAttempts*(goroutines-1))
	}
}

// ---------------------------------------------------------------------------
// #4 Duplicate callbacks have no double effect (sequential and parallel).
// ---------------------------------------------------------------------------

func TestHandleCallback_DuplicateSequential(t *testing.T) {
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-CBSEQ", 1)
	id := b.Documents[0].ID
	ctx := context.Background()
	if err := svc.ProcessBatch(ctx, "B-CBSEQ"); err != nil {
		t.Fatal(err)
	}

	cb := CallbackRequest{CallbackID: "evt-1", DocumentID: id, Status: StatusSuccess}
	for i := range 5 {
		outcome, err := svc.HandleCallbackOutcome(ctx, cb)
		if err != nil {
			t.Fatalf("delivery %d: %v", i, err)
		}
		want := CallbackDuplicate
		if i == 0 {
			want = CallbackApplied
		}
		if outcome != want {
			t.Fatalf("delivery %d outcome = %s, want %s", i, outcome, want)
		}
	}
	if d := mustDoc(t, repo, id); d.Status != StatusSuccess {
		t.Fatalf("status = %s, want SUCCESS", d.Status)
	}
	if recs := repo.Callbacks(id); len(recs) != 1 {
		t.Fatalf("callback records = %d, want 1", len(recs))
	}
	m := svc.Metrics()
	if m.CallbacksApplied != 1 || m.CallbacksDuplicate != 4 {
		t.Fatalf("metrics applied=%d duplicate=%d, want 1/4", m.CallbacksApplied, m.CallbacksDuplicate)
	}
}

func TestHandleCallback_DuplicateParallel(t *testing.T) {
	const goroutines = 64
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-CBPAR", 1)
	id := b.Documents[0].ID
	ctx := context.Background()
	if err := svc.ProcessBatch(ctx, "B-CBPAR"); err != nil {
		t.Fatal(err)
	}

	cb := CallbackRequest{CallbackID: "evt-par", DocumentID: id, Status: StatusSuccess, Message: "ok"}
	start := make(chan struct{})
	outcomes := make(chan CallbackOutcome, goroutines)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			<-start
			o, err := svc.HandleCallbackOutcome(ctx, cb)
			if err != nil {
				t.Errorf("HandleCallback: %v", err)
			}
			outcomes <- o
		})
	}
	close(start)
	wg.Wait()
	close(outcomes)

	applied := 0
	for o := range outcomes {
		if o == CallbackApplied {
			applied++
		} else if o != CallbackDuplicate {
			t.Fatalf("unexpected outcome %s", o)
		}
	}
	if applied != 1 {
		t.Fatalf("applied %d times, want exactly 1", applied)
	}
	if recs := repo.Callbacks(id); len(recs) != 1 {
		t.Fatalf("callback records = %d, want 1", len(recs))
	}
	if d := mustDoc(t, repo, id); d.Status != StatusSuccess {
		t.Fatalf("status = %s, want SUCCESS", d.Status)
	}
	if m := svc.Metrics(); m.CallbacksApplied != 1 || m.CallbacksDuplicate != goroutines-1 {
		t.Fatalf("metrics applied=%d duplicate=%d", m.CallbacksApplied, m.CallbacksDuplicate)
	}
}

// A replayed FAILED callback must not fail the document's next attempt.
func TestHandleCallback_ReplayedFailedDoesNotFailNextAttempt(t *testing.T) {
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-REPLAY", 1)
	id := b.Documents[0].ID
	ctx := context.Background()

	if err := svc.ProcessBatch(ctx, "B-REPLAY"); err != nil {
		t.Fatal(err)
	}
	failed := CallbackRequest{CallbackID: "evt-f1", DocumentID: id, Status: StatusFailed, Message: "invalid NPWP format"}
	if err := svc.HandleCallback(ctx, failed); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.RetryFailed(ctx, "B-REPLAY"); err != nil || n != 1 {
		t.Fatalf("RetryFailed = %d, %v", n, err)
	}
	if err := svc.ProcessBatch(ctx, "B-REPLAY"); err != nil {
		t.Fatal(err)
	}
	// Principal re-delivers the old FAILED event while attempt 2 is running.
	outcome, err := svc.HandleCallbackOutcome(ctx, failed)
	if err != nil || outcome != CallbackDuplicate {
		t.Fatalf("replay outcome = %s, %v; want DUPLICATE", outcome, err)
	}
	if d := mustDoc(t, repo, id); d.Status != StatusProcessing || d.AttemptCount != 2 {
		t.Fatalf("doc status=%s attempt=%d, want PROCESSING/2", d.Status, d.AttemptCount)
	}
}

// ---------------------------------------------------------------------------
// #5 A late FAILED callback never overrides SUCCESS (+ full transition table).
// ---------------------------------------------------------------------------

func TestHandleCallback_Transitions(t *testing.T) {
	type step struct {
		id      string
		status  DocStatus
		outcome CallbackOutcome
	}
	tests := []struct {
		name  string
		setup func(t *testing.T, svc *Service, client *mockClient, batchNo string) // brings the doc into its start state
		steps []step
		want  DocStatus
	}{
		{
			name:  "processing + success",
			setup: processOK,
			steps: []step{{"a", StatusSuccess, CallbackApplied}},
			want:  StatusSuccess,
		},
		{
			name:  "processing + failed",
			setup: processOK,
			steps: []step{{"a", StatusFailed, CallbackApplied}},
			want:  StatusFailed,
		},
		{
			name:  "late FAILED after SUCCESS is ignored",
			setup: processOK,
			steps: []step{{"a", StatusSuccess, CallbackApplied}, {"b", StatusFailed, CallbackIgnored}},
			want:  StatusSuccess,
		},
		{
			name:  "second SUCCESS with another id is ignored",
			setup: processOK,
			steps: []step{{"a", StatusSuccess, CallbackApplied}, {"b", StatusSuccess, CallbackIgnored}},
			want:  StatusSuccess,
		},
		{
			name:  "SUCCESS after FAILED callback wins",
			setup: processOK,
			steps: []step{{"a", StatusFailed, CallbackApplied}, {"b", StatusSuccess, CallbackApplied}},
			want:  StatusSuccess,
		},
		{
			name:  "SUCCESS after submit failure wins",
			setup: processFail,
			steps: []step{{"a", StatusSuccess, CallbackApplied}},
			want:  StatusSuccess,
		},
		{
			name:  "FAILED on FAILED is ignored",
			setup: processFail,
			steps: []step{{"a", StatusFailed, CallbackIgnored}},
			want:  StatusFailed,
		},
		{
			name:  "SUCCESS on never-submitted PENDING is ignored",
			setup: func(*testing.T, *Service, *mockClient, string) {},
			steps: []step{{"a", StatusSuccess, CallbackIgnored}},
			want:  StatusPending,
		},
		{
			name: "late SUCCESS on PENDING after retry is applied",
			setup: func(t *testing.T, svc *Service, c *mockClient, batchNo string) {
				processFail(t, svc, c, batchNo)
				if _, err := svc.RetryFailed(context.Background(), batchNo); err != nil {
					t.Fatal(err)
				}
			},
			steps: []step{{"a", StatusSuccess, CallbackApplied}},
			want:  StatusSuccess,
		},
		{
			name:  "FAILED on never-submitted PENDING is ignored",
			setup: func(*testing.T, *Service, *mockClient, string) {},
			steps: []step{{"a", StatusFailed, CallbackIgnored}},
			want:  StatusPending,
		},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newMockClient(acceptAll)
			svc, repo, _ := newTestService(t, client)
			batchNo := fmt.Sprintf("B-TR-%d", i)
			b := mustCreateBatch(t, svc, batchNo, 1)
			id := b.Documents[0].ID
			tt.setup(t, svc, client, batchNo)
			for _, s := range tt.steps {
				o, err := svc.HandleCallbackOutcome(context.Background(), CallbackRequest{
					CallbackID: tt.name + "/" + s.id, DocumentID: id, Status: s.status,
				})
				if err != nil {
					t.Fatalf("callback %s: %v", s.id, err)
				}
				if o != s.outcome {
					t.Fatalf("callback %s outcome = %s, want %s", s.id, o, s.outcome)
				}
			}
			if d := mustDoc(t, repo, id); d.Status != tt.want {
				t.Fatalf("final status = %s, want %s", d.Status, tt.want)
			}
		})
	}
}

func processOK(t *testing.T, svc *Service, c *mockClient, batchNo string) {
	t.Helper()
	c.setBehaviour(acceptAll)
	if err := svc.ProcessBatch(context.Background(), batchNo); err != nil {
		t.Fatal(err)
	}
}

func processFail(t *testing.T, svc *Service, c *mockClient, batchNo string) {
	t.Helper()
	c.setBehaviour(failAll)
	if err := svc.ProcessBatch(context.Background(), batchNo); err != nil {
		t.Fatal(err)
	}
}

// SUCCESS and FAILED racing for the same PROCESSING document: whatever the
// interleaving, the final status is SUCCESS.
func TestHandleCallback_SuccessAndFailedRace(t *testing.T) {
	const n = 30
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-RACE-CB", n)
	ctx := context.Background()
	if err := svc.ProcessBatch(ctx, "B-RACE-CB"); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, d := range b.Documents {
		for _, st := range []DocStatus{StatusSuccess, StatusFailed} {
			wg.Go(func() {
				<-start
				if err := svc.HandleCallback(ctx, CallbackRequest{
					CallbackID: d.ID + "-" + string(st), DocumentID: d.ID, Status: st,
				}); err != nil {
					t.Errorf("HandleCallback: %v", err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	for _, d := range b.Documents {
		if got := mustDoc(t, repo, d.ID); got.Status != StatusSuccess {
			t.Fatalf("doc %s = %s, want SUCCESS", d.ID, got.Status)
		}
	}
}

// ---------------------------------------------------------------------------
// #6 No race condition: everything at once, clean under -race.
// ---------------------------------------------------------------------------

func TestMixedConcurrentWorkload(t *testing.T) {
	const batches, perBatch, rounds = 3, 15, 15

	type event struct {
		docID   string
		attempt int
		status  DocStatus
	}
	var (
		qmu    sync.Mutex
		queue  []event
		notify = make(chan struct{}, 1)
	)
	push := func(e event) {
		qmu.Lock()
		queue = append(queue, e)
		qmu.Unlock()
		select {
		case notify <- struct{}{}:
		default:
		}
	}
	popAll := func() []event {
		qmu.Lock()
		defer qmu.Unlock()
		out := queue
		queue = nil
		return out
	}

	// Deterministic behaviour per (document, attempt):
	//   seq%3==0 : Submit fails on attempt 1
	//   seq%5==0 : Principal answers FAILED on attempts 1-2
	//   otherwise: accepted, Principal answers SUCCESS
	// Attempt 3 always succeeds, so every document must end SUCCESS.
	seqOf := map[string]int{}
	client := newMockClient(nil)
	svc, repo, _ := newTestService(t, client)
	var all []Document
	for i := range batches {
		b := mustCreateBatch(t, svc, fmt.Sprintf("B-MIX-%d", i), perBatch)
		for _, d := range b.Documents {
			seqOf[d.ID] = len(all)
			all = append(all, d)
		}
	}
	client.setBehaviour(func(_ context.Context, doc Document) error {
		seq := seqOf[doc.ID] // read-only after setup
		if seq%3 == 0 && doc.AttemptCount == 1 {
			return errors.New("connection reset")
		}
		st := StatusSuccess
		if seq%5 == 0 && doc.AttemptCount <= 2 {
			st = StatusFailed
		}
		push(event{docID: doc.ID, attempt: doc.AttemptCount, status: st})
		return nil
	})

	ctx := context.Background()
	deliver := func(e event) {
		cb := CallbackRequest{
			CallbackID: fmt.Sprintf("%s#%d", e.docID, e.attempt), DocumentID: e.docID, Status: e.status,
		}
		// Every event is delivered twice, concurrently: duplicates must be no-ops.
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				if err := svc.HandleCallback(ctx, cb); err != nil {
					t.Errorf("HandleCallback: %v", err)
				}
			})
		}
		wg.Wait()
	}

	// Phase 1: chaos. Processing, callbacks, retries and status reads all
	// run at the same time.
	stop := make(chan struct{})
	var callbacks sync.WaitGroup
	callbacks.Go(func() {
		for {
			select {
			case <-notify:
				for _, e := range popAll() {
					deliver(e)
				}
			case <-stop:
				return
			}
		}
	})

	var workers sync.WaitGroup
	for i := range batches {
		batchNo := fmt.Sprintf("B-MIX-%d", i)
		workers.Go(func() {
			for range rounds {
				if err := svc.ProcessBatch(ctx, batchNo); err != nil {
					t.Errorf("ProcessBatch: %v", err)
				}
			}
		})
		workers.Go(func() {
			for range rounds {
				if _, err := svc.RetryFailed(ctx, batchNo); err != nil {
					t.Errorf("RetryFailed: %v", err)
				}
			}
		})
		workers.Go(func() {
			for range rounds {
				st, err := svc.GetBatchStatus(ctx, batchNo)
				if err != nil {
					t.Errorf("GetBatchStatus: %v", err)
					return
				}
				sum := 0
				for _, c := range st.Counts {
					sum += c
				}
				if sum != st.Total || st.Total != perBatch {
					t.Errorf("inconsistent status snapshot: %+v", st)
				}
			}
		})
	}
	workers.Wait()
	close(stop)
	callbacks.Wait()

	// Phase 2: converge deterministically.
	for round := 0; round < 10; round++ {
		for _, e := range popAll() {
			deliver(e)
		}
		done := true
		for i := range batches {
			batchNo := fmt.Sprintf("B-MIX-%d", i)
			if !mustStatus(t, svc, batchNo).Done {
				done = false
			}
			if _, err := svc.RetryFailed(ctx, batchNo); err != nil {
				t.Fatal(err)
			}
			if err := svc.ProcessBatch(ctx, batchNo); err != nil {
				t.Fatal(err)
			}
		}
		if done {
			break
		}
	}

	for _, d := range all {
		got := mustDoc(t, repo, d.ID)
		calls := client.callsFor(d.ID)
		if got.Status != StatusSuccess {
			t.Errorf("doc %s (seq %d) = %s attempt %d, want SUCCESS", d.ID, seqOf[d.ID], got.Status, got.AttemptCount)
		}
		if calls < 1 || calls > MaxAttempts || calls != got.AttemptCount {
			t.Errorf("doc %s: Submit calls=%d attempt=%d", d.ID, calls, got.AttemptCount)
		}
	}
	for i := range batches {
		if st := mustStatus(t, svc, fmt.Sprintf("B-MIX-%d", i)); !st.Done || st.Counts[StatusSuccess] != perBatch {
			t.Errorf("batch %d status = %+v", i, st)
		}
	}
}

// ---------------------------------------------------------------------------
// #7 Context cancellation: returns context.Canceled, no goroutine leak, no
// document stuck in PROCESSING.
// ---------------------------------------------------------------------------

func TestProcessBatch_ContextCancel(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	const n = 20
	entered := make(chan string, n)
	client := newMockClient(func(ctx context.Context, doc Document) error {
		entered <- doc.ID
		<-ctx.Done() // a slow Principal: only returns when cancelled
		return ctx.Err()
	})
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-CANCEL", n)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- svc.ProcessBatch(ctx, "B-CANCEL") }()

	inflight := map[string]bool{}
	for range MaxConcurrent {
		inflight[<-entered] = true
	}
	cancel() // cancel in the middle of the batch
	err := <-errCh
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ProcessBatch error = %v, want context.Canceled", err)
	}

	counts := countStatuses(t, repo, b.ID)
	if counts[StatusProcessing] != 0 {
		t.Fatalf("%d documents stuck in PROCESSING", counts[StatusProcessing])
	}
	for _, d := range b.Documents {
		got := mustDoc(t, repo, d.ID)
		if inflight[d.ID] {
			// The request was in flight: it counts as a failed attempt and
			// is recoverable through RetryFailed.
			if got.Status != StatusFailed || got.AttemptCount != 1 || !errors.Is(got.LastError, context.Canceled) {
				t.Errorf("in-flight doc %s: status=%s attempt=%d err=%v", d.ID, got.Status, got.AttemptCount, got.LastError)
			}
		} else if got.Status != StatusPending || got.AttemptCount != 0 {
			t.Errorf("untouched doc %s: status=%s attempt=%d, want PENDING/0", d.ID, got.Status, got.AttemptCount)
		}
	}

	// Recovery: the batch can be finished afterwards.
	client.setBehaviour(acceptAll)
	if got, err := svc.RetryFailed(context.Background(), "B-CANCEL"); err != nil || got != MaxConcurrent {
		t.Fatalf("RetryFailed = %d, %v; want %d", got, err, MaxConcurrent)
	}
	if err := svc.ProcessBatch(context.Background(), "B-CANCEL"); err != nil {
		t.Fatal(err)
	}
	if c := countStatuses(t, repo, b.ID); c[StatusProcessing] != n {
		t.Fatalf("after recovery: %v, want all %d PROCESSING (awaiting callback)", c, n)
	}
}

func TestProcessBatch_ContextDeadline(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	const n = 10
	client := newMockClient(func(ctx context.Context, _ Document) error {
		<-ctx.Done() // only the deadline ends the call
		return ctx.Err()
	})
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-DEADLINE", n)

	// The assertions do not depend on WHEN the deadline fires: whatever the
	// timing, the error is DeadlineExceeded, nothing stays PROCESSING and
	// every Submit call left a FAILED document behind.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := svc.ProcessBatch(ctx, "B-DEADLINE"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	c := countStatuses(t, repo, b.ID)
	if c[StatusProcessing] != 0 {
		t.Fatalf("documents stuck in PROCESSING: %v", c)
	}
	if c[StatusFailed]+c[StatusPending] != n || int64(c[StatusFailed]) != client.total.Load() {
		t.Fatalf("statuses %v do not match %d Submit calls", c, client.total.Load())
	}
}

func TestProcessBatch_AlreadyCancelled(t *testing.T) {
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-PRECANCEL", 5)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := svc.ProcessBatch(ctx, "B-PRECANCEL"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if client.total.Load() != 0 {
		t.Fatal("Submit must not be called with a cancelled context")
	}
	if c := countStatuses(t, repo, b.ID); c[StatusPending] != 5 {
		t.Fatalf("statuses = %v", c)
	}
}

// cancelAfterClaimRepo cancels the caller's context right after a successful
// claim: it reproduces "cancelled between claim and Submit" deterministically.
type cancelAfterClaimRepo struct {
	*MemoryRepository
	cancel context.CancelFunc
}

func (r *cancelAfterClaimRepo) ClaimDocument(ctx context.Context, id string, now time.Time) (*Document, error) {
	d, err := r.MemoryRepository.ClaimDocument(ctx, id, now)
	if err == nil {
		r.cancel()
	}
	return d, err
}

func TestProcessDocument_CancelBetweenClaimAndSubmitReleasesClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := NewMemoryRepository()
	repo := &cancelAfterClaimRepo{MemoryRepository: mem, cancel: cancel}
	client := newMockClient(acceptAll)
	svc := NewService(repo, client)
	b, err := svc.CreateBatch(context.Background(), "B-RELEASE", makeDocs(1))
	if err != nil {
		t.Fatal(err)
	}
	id := b.Documents[0].ID

	if err := svc.ProcessDocument(ctx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if client.total.Load() != 0 {
		t.Fatal("Submit must not run after cancellation")
	}
	d := mustDoc(t, mem, id)
	if d.Status != StatusPending || d.AttemptCount != 0 {
		t.Fatalf("doc status=%s attempt=%d, want PENDING/0 (claim released)", d.Status, d.AttemptCount)
	}
	if svc.Metrics().ClaimsReleased != 1 {
		t.Fatal("ClaimsReleased metric not incremented")
	}
}

// ---------------------------------------------------------------------------
// #8 SUCCESS documents are never processed again.
// ---------------------------------------------------------------------------

func TestSuccessIsNotReprocessed(t *testing.T) {
	const n = 10
	client := newMockClient(acceptAll)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-SUCCESS", n)
	ctx := context.Background()

	if err := svc.ProcessBatch(ctx, "B-SUCCESS"); err != nil {
		t.Fatal(err)
	}
	// Even documents succeed, odd documents fail at the Principal.
	for i, d := range b.Documents {
		st := StatusSuccess
		if i%2 == 1 {
			st = StatusFailed
		}
		if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "first-" + d.ID, DocumentID: d.ID, Status: st}); err != nil {
			t.Fatal(err)
		}
	}

	// Second ProcessBatch: nothing is PENDING, so nothing is submitted.
	if err := svc.ProcessBatch(ctx, "B-SUCCESS"); err != nil {
		t.Fatal(err)
	}
	if got := client.total.Load(); got != n {
		t.Fatalf("Submit calls after 2nd ProcessBatch = %d, want %d", got, n)
	}

	// Retry: only the FAILED half is resubmitted.
	if got, err := svc.RetryFailed(ctx, "B-SUCCESS"); err != nil || got != n/2 {
		t.Fatalf("RetryFailed = %d, %v; want %d", got, err, n/2)
	}
	if err := svc.ProcessBatch(ctx, "B-SUCCESS"); err != nil {
		t.Fatal(err)
	}
	for i, d := range b.Documents {
		want := 1
		if i%2 == 1 {
			want = 2
		}
		if c := client.callsFor(d.ID); c != want {
			t.Errorf("doc %d: Submit calls = %d, want %d", i, c, want)
		}
		if i%2 == 0 {
			// Direct ProcessDocument on SUCCESS is a silent skip.
			if err := svc.ProcessDocument(ctx, d.ID); err != nil {
				t.Errorf("ProcessDocument(SUCCESS) = %v", err)
			}
			if c := client.callsFor(d.ID); c != 1 {
				t.Errorf("SUCCESS doc %d was resubmitted", i)
			}
			if got := mustDoc(t, repo, d.ID); got.Status != StatusSuccess {
				t.Errorf("SUCCESS doc %d changed to %s", i, got.Status)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Submit timeout.
// ---------------------------------------------------------------------------

func TestProcessDocument_SubmitTimeout(t *testing.T) {
	client := newMockClient(func(ctx context.Context, _ Document) error {
		<-ctx.Done() // never answers: only the per-request timeout ends the call
		return ctx.Err()
	})
	svc, repo, _ := newTestService(t, client, WithSubmitTimeout(20*time.Millisecond))
	b := mustCreateBatch(t, svc, "B-TIMEOUT", 1)
	id := b.Documents[0].ID
	ctx := context.Background()

	err := svc.ProcessDocument(ctx, id)
	for _, target := range []error{ErrSubmitFailed, ErrSubmitTimeout, context.DeadlineExceeded} {
		if !errors.Is(err, target) {
			t.Errorf("error %v does not wrap %v", err, target)
		}
	}
	d := mustDoc(t, repo, id)
	if d.Status != StatusFailed || d.AttemptCount != 1 || !errors.Is(d.LastError, ErrSubmitTimeout) {
		t.Fatalf("doc status=%s attempt=%d err=%v", d.Status, d.AttemptCount, d.LastError)
	}
	if m := svc.Metrics(); m.SubmitTimeouts != 1 || m.SubmitFailed != 1 {
		t.Fatalf("metrics = %+v", m)
	}

	// ProcessBatch treats a timeout like any failed request: not fatal.
	if _, err := svc.RetryFailed(ctx, "B-TIMEOUT"); err != nil {
		t.Fatal(err)
	}
	if err := svc.ProcessBatch(ctx, "B-TIMEOUT"); err != nil {
		t.Fatalf("ProcessBatch must not fail on a submit timeout: %v", err)
	}
	if d := mustDoc(t, repo, id); d.Status != StatusFailed || d.AttemptCount != 2 {
		t.Fatalf("after 2nd attempt: status=%s attempt=%d", d.Status, d.AttemptCount)
	}
}

// A Submit error that arrives after a SUCCESS callback must not downgrade the
// document (the guarded MarkFailed only touches PROCESSING).
func TestProcessDocument_SubmitErrorAfterSuccessCallback(t *testing.T) {
	var svc *Service
	client := newMockClient(nil)
	svc, repo, _ := newTestService(t, client)
	b := mustCreateBatch(t, svc, "B-ORDER", 1)
	id := b.Documents[0].ID
	client.setBehaviour(func(ctx context.Context, doc Document) error {
		// The Principal processed it and called back before our HTTP call
		// returned, then the connection dropped.
		if err := svc.HandleCallback(ctx, CallbackRequest{CallbackID: "fast", DocumentID: doc.ID, Status: StatusSuccess}); err != nil {
			t.Error(err)
		}
		return errors.New("read: connection reset by peer")
	})
	err := svc.ProcessDocument(context.Background(), id)
	if !errors.Is(err, ErrSubmitFailed) {
		t.Fatalf("err = %v", err)
	}
	if d := mustDoc(t, repo, id); d.Status != StatusSuccess {
		t.Fatalf("status = %s, want SUCCESS", d.Status)
	}
}
