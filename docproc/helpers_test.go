package docproc

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock. No test depends on wall time.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// mockClient is a PrincipalClient that records every call, tracks how many
// calls are in flight at the same time, and delegates the result to a
// swappable behaviour function.
type mockClient struct {
	inflight    atomic.Int64
	maxInflight atomic.Int64
	total       atomic.Int64

	mu    sync.Mutex
	calls map[string]int // document ID -> Submit calls
	fn    func(ctx context.Context, doc Document) error
}

func newMockClient(fn func(ctx context.Context, doc Document) error) *mockClient {
	return &mockClient{calls: make(map[string]int), fn: fn}
}

func (m *mockClient) Submit(ctx context.Context, doc Document) error {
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
	m.calls[doc.ID]++
	fn := m.fn
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, doc)
}

func (m *mockClient) setBehaviour(fn func(ctx context.Context, doc Document) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fn = fn
}

func (m *mockClient) callsFor(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[id]
}

func acceptAll(context.Context, Document) error { return nil }

func failAll(context.Context, Document) error { return fmt.Errorf("principal unavailable: 503") }

// newTestService wires a Service with an in-memory repository and a fake
// clock.
func newTestService(t testing.TB, client PrincipalClient, opts ...Option) (*Service, *MemoryRepository, *fakeClock) {
	t.Helper()
	repo := NewMemoryRepository()
	clock := newFakeClock()
	svc := NewService(repo, client, append([]Option{WithClock(clock.Now)}, opts...)...)
	return svc, repo, clock
}

func makeDocs(n int) []Document {
	docs := make([]Document, n)
	for i := range docs {
		docs[i] = Document{
			DocumentNo: fmt.Sprintf("DOC-%04d", i+1),
			Payload:    []byte(fmt.Sprintf(`{"seq":%d}`, i+1)),
		}
	}
	return docs
}

func mustCreateBatch(t testing.TB, svc *Service, batchNo string, n int) *Batch {
	t.Helper()
	b, err := svc.CreateBatch(context.Background(), batchNo, makeDocs(n))
	if err != nil {
		t.Fatalf("CreateBatch(%s): %v", batchNo, err)
	}
	return b
}

func mustDoc(t testing.TB, repo *MemoryRepository, id string) Document {
	t.Helper()
	d, err := repo.GetDocument(context.Background(), id)
	if err != nil {
		t.Fatalf("GetDocument(%s): %v", id, err)
	}
	return *d
}

func mustStatus(t testing.TB, svc *Service, batchNo string) *BatchStatus {
	t.Helper()
	st, err := svc.GetBatchStatus(context.Background(), batchNo)
	if err != nil {
		t.Fatalf("GetBatchStatus(%s): %v", batchNo, err)
	}
	return st
}

func countStatuses(t testing.TB, repo *MemoryRepository, batchID string) map[DocStatus]int {
	t.Helper()
	docs, err := repo.ListDocuments(context.Background(), batchID, "")
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	out := map[DocStatus]int{}
	for _, d := range docs {
		out[d.Status]++
	}
	return out
}
