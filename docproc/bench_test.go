package docproc

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkProcessBatch measures orchestration overhead (claim, semaphore,
// worker pool) with a Principal that answers instantly.
func BenchmarkProcessBatch(b *testing.B) {
	for _, size := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("docs=%d", size), func(b *testing.B) {
			svc, _, _ := newTestService(b, newMockClient(acceptAll))
			docs := makeDocs(size)
			ctx := context.Background()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				batchNo := fmt.Sprintf("BENCH-%d", i)
				i++
				b.StopTimer()
				if _, err := svc.CreateBatch(ctx, batchNo, docs); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				if err := svc.ProcessBatch(ctx, batchNo); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkHandleCallbackParallel measures callback throughput, including
// duplicates, under parallel load.
func BenchmarkHandleCallbackParallel(b *testing.B) {
	const docsN = 1000
	svc, _, _ := newTestService(b, newMockClient(acceptAll))
	batch := mustCreateBatch(b, svc, "BENCH-CB", docsN)
	ctx := context.Background()
	if err := svc.ProcessBatch(ctx, "BENCH-CB"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			d := batch.Documents[i%docsN]
			// i/2: every callback ID is delivered about twice -> duplicates.
			cb := CallbackRequest{CallbackID: fmt.Sprintf("cb-%d", i/2), DocumentID: d.ID, Status: StatusSuccess}
			if err := svc.HandleCallback(ctx, cb); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}
