//go:build integration

// Integration tests against a real PostgreSQL.
//
//	go test -race -tags integration ./pgrepo/...
//
// Uses DOCPROC_PG_DSN when set (e.g. a docker postgres), otherwise downloads
// and starts an embedded PostgreSQL 16 (no Docker needed).
package pgrepo

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"docproc-service/docproc"
)

var pool *pgxpool.Pool // set once in TestMain, read-only afterwards

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	dsn := os.Getenv("DOCPROC_PG_DSN")
	if dsn == "" {
		port, err := freePort()
		if err != nil {
			fmt.Fprintln(os.Stderr, "free port:", err)
			return 1
		}
		dir, err := os.MkdirTemp("", "docproc-pg")
		if err != nil {
			fmt.Fprintln(os.Stderr, "temp dir:", err)
			return 1
		}
		defer os.RemoveAll(dir)
		pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
			Version(embeddedpostgres.V16).
			Port(uint32(port)).
			RuntimePath(filepath.Join(dir, "runtime")).
			DataPath(filepath.Join(dir, "data")).
			Logger(nil))
		if err := pg.Start(); err != nil {
			fmt.Fprintln(os.Stderr, "start embedded postgres:", err)
			return 1
		}
		defer func() { _ = pg.Stop() }()
		dsn = fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port)
	}

	var err error
	pool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		return 1
	}
	defer pool.Close()

	schema, err := os.ReadFile("../db/schema.sql")
	if err != nil {
		fmt.Fprintln(os.Stderr, "read schema:", err)
		return 1
	}
	// Applied twice: the schema must be re-runnable (IF NOT EXISTS).
	for range 2 {
		if _, err := pool.Exec(ctx, string(schema)); err != nil {
			fmt.Fprintln(os.Stderr, "apply schema:", err)
			return 1
		}
	}
	return m.Run()
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func reset(t *testing.T) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`TRUNCATE document_callbacks, documents, batches RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); c.now = c.now.Add(d); c.mu.Unlock() }

type mockClient struct {
	inflight, maxInflight, total atomic.Int64
	mu                           sync.Mutex
	calls                        map[string]int
	fn                           func(ctx context.Context, d docproc.Document) error
}

func newMock(fn func(ctx context.Context, d docproc.Document) error) *mockClient {
	return &mockClient{calls: map[string]int{}, fn: fn}
}

func (m *mockClient) Submit(ctx context.Context, d docproc.Document) error {
	cur := m.inflight.Add(1)
	defer m.inflight.Add(-1)
	for {
		old := m.maxInflight.Load()
		if cur <= old || m.maxInflight.CompareAndSwap(old, cur) {
			break
		}
	}
	m.total.Add(1)
	m.mu.Lock()
	m.calls[d.ID]++
	fn := m.fn
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, d)
}

func (m *mockClient) set(fn func(ctx context.Context, d docproc.Document) error) {
	m.mu.Lock()
	m.fn = fn
	m.mu.Unlock()
}

func (m *mockClient) callsFor(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[id]
}

func newSvc(t *testing.T, client docproc.PrincipalClient, opts ...docproc.Option) (*docproc.Service, *Repository, *fakeClock) {
	t.Helper()
	reset(t)
	clock := &fakeClock{now: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
	repo := New(pool)
	return docproc.NewService(repo, client, append([]docproc.Option{docproc.WithClock(clock.Now)}, opts...)...), repo, clock
}

func docs(n int) []docproc.Document {
	out := make([]docproc.Document, n)
	for i := range out {
		out[i] = docproc.Document{DocumentNo: fmt.Sprintf("DOC-%03d", i+1), Payload: []byte(fmt.Sprintf(`{"seq": %d}`, i+1))}
	}
	return out
}

func mustBatch(t *testing.T, svc *docproc.Service, no string, n int) *docproc.Batch {
	t.Helper()
	b, err := svc.CreateBatch(context.Background(), no, docs(n))
	if err != nil {
		t.Fatalf("CreateBatch: %v", err)
	}
	return b
}

func mustDoc(t *testing.T, repo *Repository, id string) *docproc.Document {
	t.Helper()
	d, err := repo.GetDocument(context.Background(), id)
	if err != nil {
		t.Fatalf("GetDocument: %v", err)
	}
	return d
}

// ---------------------------------------------------------------------------
// queries.sql
// ---------------------------------------------------------------------------

type namedQuery struct {
	name string
	exec bool
	sql  string
}

func loadQueries(t *testing.T) map[string]namedQuery {
	t.Helper()
	f, err := os.Open("../db/queries.sql")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]namedQuery{}
	var cur *namedQuery
	var sb strings.Builder
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "-- name:") {
			fields := strings.Fields(strings.TrimPrefix(trimmed, "-- name:"))
			cur = &namedQuery{name: fields[0], exec: len(fields) > 1 && fields[1] == "[exec]"}
			sb.Reset()
			continue
		}
		if cur == nil {
			continue
		}
		sb.WriteString(line)
		sb.WriteByte('\n')
		if strings.HasSuffix(trimmed, ";") {
			cur.sql = strings.TrimSuffix(strings.TrimSpace(sb.String()), ";")
			out[cur.name] = *cur
			cur = nil
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every statement in db/queries.sql must parse and type-check on PostgreSQL.
func TestQueriesFileIsValid(t *testing.T) {
	reset(t)
	ctx := context.Background()
	qs := loadQueries(t)
	if len(qs) < 20 {
		t.Fatalf("parsed only %d named queries", len(qs))
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for name, q := range qs {
		if q.exec {
			if _, err := conn.Exec(ctx, q.sql); err != nil {
				t.Errorf("%s: exec: %v", name, err)
			}
			continue
		}
		if _, err := conn.Conn().Prepare(ctx, name, q.sql); err != nil {
			t.Errorf("%s: prepare: %v\n%s", name, err, q.sql)
		}
	}
}

// q5 with SKIP LOCKED: two workers claiming at the same time get disjoint
// sets of documents.
func TestQ5ClaimSkipLockedDisjoint(t *testing.T) {
	svc, _, _ := newSvc(t, newMock(nil))
	b := mustBatch(t, svc, "B-Q5", 10)
	q := loadQueries(t)["q5_claim_pending_documents"].sql
	ctx := context.Background()

	// Worker A claims inside an open transaction (locks held), worker B
	// claims meanwhile: B must skip A's rows instead of waiting.
	txA, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	idsA := claimIDs(t, txA, q, b.ID, 4)

	idsB := claimIDs(t, pool, q, b.ID, 10) // would block without SKIP LOCKED
	if len(idsA) != 4 || len(idsB) != 6 {
		t.Fatalf("A got %d, B got %d; want 4 and 6", len(idsA), len(idsB))
	}
	for id := range idsA {
		if idsB[id] {
			t.Fatalf("document %d claimed by both workers", id)
		}
	}
	if err := txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var processing, attempts int
	if err := pool.QueryRow(ctx, `SELECT count(*), sum(attempt_count) FROM documents WHERE status = 'PROCESSING'`).Scan(&processing, &attempts); err != nil {
		t.Fatal(err)
	}
	if processing != 10 || attempts != 10 {
		t.Fatalf("processing=%d attempts=%d, want 10/10", processing, attempts)
	}
}

func mustInt(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func claimIDs(t *testing.T, q querier, sql, batchID string, limit int) map[int64]bool {
	t.Helper()
	rows, err := q.Query(context.Background(), sql, mustInt(t, batchID), limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]bool{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		out[vals[0].(int64)] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// q7e single-statement callback: new vs duplicate, late FAILED ignored.
func TestQ7eSingleStatementCallback(t *testing.T) {
	svc, repo, _ := newSvc(t, newMock(nil))
	b := mustBatch(t, svc, "B-Q7E", 1)
	id := b.Documents[0].ID
	ctx := context.Background()
	if err := svc.ProcessBatch(ctx, "B-Q7E"); err != nil {
		t.Fatal(err)
	}
	q := loadQueries(t)["q7e_callback_single_statement"].sql
	exec := func(cbID, status string) (isNew, applied bool) {
		t.Helper()
		var rowID *int64
		if err := pool.QueryRow(ctx, q, mustInt(t, id), cbID, status, "msg", `{}`, nil).Scan(&rowID, &isNew, &applied); err != nil {
			t.Fatal(err)
		}
		return isNew, applied
	}
	if n, a := exec("e1", "SUCCESS"); !n || !a {
		t.Fatalf("first SUCCESS: new=%v applied=%v", n, a)
	}
	if n, a := exec("e1", "SUCCESS"); n || a {
		t.Fatalf("duplicate: new=%v applied=%v", n, a)
	}
	if n, a := exec("e2", "FAILED"); !n || a {
		t.Fatalf("late FAILED: new=%v applied=%v", n, a)
	}
	if d := mustDoc(t, repo, id); d.Status != docproc.StatusSuccess {
		t.Fatalf("status = %s", d.Status)
	}
}

// ---------------------------------------------------------------------------
// Repository + Service on PostgreSQL
// ---------------------------------------------------------------------------

func TestPG_CreateBatchConcurrentSameNo(t *testing.T) {
	svc, repo, _ := newSvc(t, newMock(nil))
	const g = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	var created, conflicts atomic.Int64
	for range g {
		wg.Go(func() {
			<-start
			_, err := svc.CreateBatch(context.Background(), "B-SAME", docs(5))
			switch {
			case err == nil:
				created.Add(1)
			case errors.Is(err, docproc.ErrBatchAlreadyExists):
				conflicts.Add(1)
			default:
				t.Errorf("unexpected: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	if created.Load() != 1 || conflicts.Load() != g-1 {
		t.Fatalf("created=%d conflicts=%d", created.Load(), conflicts.Load())
	}
	b, err := repo.GetBatchByNo(context.Background(), "B-SAME")
	if err != nil {
		t.Fatal(err)
	}
	ds, err := repo.ListDocuments(context.Background(), b.ID, "")
	if err != nil || len(ds) != 5 {
		t.Fatalf("documents = %d, %v", len(ds), err)
	}
	for i, d := range ds {
		if d.DocumentNo != fmt.Sprintf("DOC-%03d", i+1) || d.Status != docproc.StatusPending {
			t.Fatalf("doc %d = %+v", i, d)
		}
	}
}

func TestPG_ClaimSameDocumentConcurrently(t *testing.T) {
	svc, repo, clock := newSvc(t, newMock(nil))
	b := mustBatch(t, svc, "B-CLAIM", 1)
	id := b.Documents[0].ID
	const g = 24
	start := make(chan struct{})
	var wg sync.WaitGroup
	var won, skipped atomic.Int64
	for range g {
		wg.Go(func() {
			<-start
			_, err := repo.ClaimDocument(context.Background(), id, clock.Now())
			switch {
			case err == nil:
				won.Add(1)
			case errors.Is(err, docproc.ErrNotClaimable):
				skipped.Add(1)
			default:
				t.Errorf("unexpected: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	if won.Load() != 1 || skipped.Load() != g-1 {
		t.Fatalf("won=%d skipped=%d", won.Load(), skipped.Load())
	}
	if d := mustDoc(t, repo, id); d.Status != docproc.StatusProcessing || d.AttemptCount != 1 || d.ClaimedAt.IsZero() {
		t.Fatalf("doc = %+v", d)
	}
	if _, err := repo.ClaimDocument(context.Background(), "999999", clock.Now()); !errors.Is(err, docproc.ErrDocumentNotFound) {
		t.Fatalf("missing doc err = %v", err)
	}
}

func TestPG_ProcessBatchConcurrencyAndCallbacks(t *testing.T) {
	const n = 20
	entered := make(chan struct{}, n)
	gate := make(chan struct{})
	client := newMock(func(ctx context.Context, _ docproc.Document) error {
		entered <- struct{}{}
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	svc, repo, _ := newSvc(t, client)
	b := mustBatch(t, svc, "B-PG-FLOW", n)
	ctx := context.Background()

	errCh := make(chan error, 1)
	go func() { errCh <- svc.ProcessBatch(ctx, "B-PG-FLOW") }()
	for range docproc.MaxConcurrent {
		<-entered
	}
	if got := client.inflight.Load(); got != docproc.MaxConcurrent {
		t.Fatalf("in-flight = %d", got)
	}
	close(gate)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if client.maxInflight.Load() != docproc.MaxConcurrent || client.total.Load() != n {
		t.Fatalf("max=%d total=%d", client.maxInflight.Load(), client.total.Load())
	}

	// Same callback delivered 16 times in parallel for document 0.
	id0 := b.Documents[0].ID
	var wg sync.WaitGroup
	var applied atomic.Int64
	start := make(chan struct{})
	for range 16 {
		wg.Go(func() {
			<-start
			o, err := svc.HandleCallbackOutcome(ctx, docproc.CallbackRequest{CallbackID: "pg-dup", DocumentID: id0, Status: docproc.StatusSuccess})
			if err != nil {
				t.Errorf("callback: %v", err)
			}
			if o == docproc.CallbackApplied {
				applied.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	var rows, appliedRows int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE applied) FROM document_callbacks WHERE callback_id = 'pg-dup'`).Scan(&rows, &appliedRows); err != nil {
		t.Fatal(err)
	}
	if applied.Load() != 1 || rows != 1 || appliedRows != 1 {
		t.Fatalf("applied=%d rows=%d appliedRows=%d", applied.Load(), rows, appliedRows)
	}

	// Late FAILED after SUCCESS is recorded but ignored.
	o, err := svc.HandleCallbackOutcome(ctx, docproc.CallbackRequest{CallbackID: "pg-late", DocumentID: id0, Status: docproc.StatusFailed, Message: "late"})
	if err != nil || o != docproc.CallbackIgnored {
		t.Fatalf("late FAILED = %s, %v", o, err)
	}
	if d := mustDoc(t, repo, id0); d.Status != docproc.StatusSuccess {
		t.Fatalf("status = %s", d.Status)
	}

	// The rest: SUCCESS and FAILED racing for the same document -> SUCCESS.
	start = make(chan struct{})
	for _, d := range b.Documents[1:] {
		for _, st := range []docproc.DocStatus{docproc.StatusSuccess, docproc.StatusFailed} {
			wg.Go(func() {
				<-start
				if err := svc.HandleCallback(ctx, docproc.CallbackRequest{CallbackID: d.ID + string(st), DocumentID: d.ID, Status: st}); err != nil {
					t.Errorf("callback: %v", err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	st, err := svc.GetBatchStatus(ctx, "B-PG-FLOW")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Done || st.State != docproc.BatchCompleted || st.Counts[docproc.StatusSuccess] != n {
		t.Fatalf("status = %+v", st)
	}

	// SUCCESS is never processed again.
	if err := svc.ProcessBatch(ctx, "B-PG-FLOW"); err != nil {
		t.Fatal(err)
	}
	if client.total.Load() != n {
		t.Fatalf("resubmitted SUCCESS documents: %d calls", client.total.Load())
	}
}

func TestPG_RetryLimitAndBackoff(t *testing.T) {
	client := newMock(func(context.Context, docproc.Document) error { return errors.New("503") })
	backoff := func(attempt int) time.Duration { return time.Duration(attempt) * time.Minute }
	svc, repo, clock := newSvc(t, client, docproc.WithBackoff(backoff))
	b := mustBatch(t, svc, "B-PG-RETRY", 3)
	ctx := context.Background()

	for round := range 5 {
		if err := svc.ProcessBatch(ctx, "B-PG-RETRY"); err != nil {
			t.Fatal(err)
		}
		if n, _ := svc.RetryFailed(ctx, "B-PG-RETRY"); n != 0 {
			t.Fatalf("round %d: retried inside backoff window", round)
		}
		clock.Advance(10 * time.Minute)
		if _, err := svc.RetryFailed(ctx, "B-PG-RETRY"); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range b.Documents {
		if c := client.callsFor(d.ID); c != docproc.MaxAttempts {
			t.Fatalf("doc %s: %d calls, want %d", d.ID, c, docproc.MaxAttempts)
		}
		got := mustDoc(t, repo, d.ID)
		if got.Status != docproc.StatusFailed || got.AttemptCount != docproc.MaxAttempts || got.LastError == nil {
			t.Fatalf("doc = %+v", got)
		}
	}
	st, _ := svc.GetBatchStatus(ctx, "B-PG-RETRY")
	if !st.Done || st.Retryable != 0 {
		t.Fatalf("status = %+v", st)
	}
	// The CHECK constraint refuses a 4th attempt even from raw SQL.
	_, err := pool.Exec(ctx, `UPDATE documents SET attempt_count = attempt_count + 1 WHERE id = $1`, mustInt(t, b.Documents[0].ID))
	if err == nil || !strings.Contains(err.Error(), "documents_attempts_check") {
		t.Fatalf("expected documents_attempts_check violation, got %v", err)
	}
}

func TestPG_CancelAndLeaseRecovery(t *testing.T) {
	const n = 12
	entered := make(chan struct{}, n)
	client := newMock(func(ctx context.Context, _ docproc.Document) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	svc, repo, clock := newSvc(t, client)
	b := mustBatch(t, svc, "B-PG-CANCEL", n)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- svc.ProcessBatch(ctx, "B-PG-CANCEL") }()
	for range docproc.MaxConcurrent {
		<-entered
	}
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	counts, err := repo.CountByStatus(context.Background(), b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Counts[docproc.StatusProcessing] != 0 || counts.Counts[docproc.StatusFailed] != docproc.MaxConcurrent || counts.Counts[docproc.StatusPending] != n-docproc.MaxConcurrent {
		t.Fatalf("counts = %+v", counts.Counts)
	}

	// Lease recovery: claim one document, let the lease expire.
	client.set(nil)
	pendingID := ""
	for _, d := range b.Documents {
		if got := mustDoc(t, repo, d.ID); got.Status == docproc.StatusPending {
			pendingID = d.ID
			break
		}
	}
	if err := svc.ProcessDocument(context.Background(), pendingID); err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.RecoverStuck(context.Background(), 15*time.Minute); n != 0 {
		t.Fatalf("recovered before lease expired: %d", n)
	}
	clock.Advance(15 * time.Minute)
	if n, err := svc.RecoverStuck(context.Background(), 15*time.Minute); err != nil || n != 1 {
		t.Fatalf("RecoverStuck = %d, %v", n, err)
	}
	if d := mustDoc(t, repo, pendingID); d.Status != docproc.StatusFailed || d.LastError == nil || !d.ClaimedAt.IsZero() {
		t.Fatalf("recovered doc = %+v", d)
	}
}
