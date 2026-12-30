// Command demo runs the whole flow end to end with an in-memory repository
// and a simulated Principal that answers through real HTTP callbacks:
//
//	go run ./cmd/demo -docs 50 -fail-rate 0.3
//
// The simulated Principal accepts most requests, rejects some (Submit error),
// and later POSTs SUCCESS/FAILED callbacks to the service's HTTP endpoint,
// sometimes twice (duplicate delivery). The demo loops
// ProcessBatch -> wait for callbacks -> RetryFailed until the batch is done.
// Ctrl+C triggers a graceful shutdown.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"docproc-service/docproc"
)

func main() {
	var (
		docsN    = flag.Int("docs", 30, "number of documents in the batch")
		failRate = flag.Float64("fail-rate", 0.25, "probability that a submit or a callback fails")
		dupRate  = flag.Float64("dup-rate", 0.3, "probability that a callback is delivered twice")
		seed     = flag.Uint64("seed", 42, "random seed (same seed = same run)")
		addr     = flag.String("addr", "127.0.0.1:0", "callback HTTP listen address")
		verbose  = flag.Bool("v", false, "debug logging")
	)
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, *docsN, *failRate, *dupRate, *seed, *addr); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("demo failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, docsN int, failRate, dupRate float64, seed uint64, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	callbackURL := "http://" + ln.Addr().String() + "/callbacks"

	principal := &simPrincipal{
		url:      callbackURL,
		failRate: failRate,
		dupRate:  dupRate,
		rng:      rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		http:     &http.Client{Timeout: 5 * time.Second},
		log:      logger,
	}
	repo := docproc.NewMemoryRepository()
	svc := docproc.NewService(repo, principal,
		docproc.WithLogger(logger),
		docproc.WithSubmitTimeout(2*time.Second),
		docproc.WithBackoff(docproc.ExponentialBackoff(50*time.Millisecond, time.Second, nil)),
	)

	mux := http.NewServeMux()
	mux.Handle("/callbacks", docproc.CallbackHandler(svc))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	srvErr := make(chan error, 1)
	go func() { srvErr <- srv.Serve(ln) }()
	logger.Info("callback endpoint listening", "url", callbackURL)

	// Background lease recovery (graceful: stops with ctx).
	recoveryCtx, stopRecovery := context.WithCancel(ctx)
	var bg sync.WaitGroup
	bg.Go(func() { _ = svc.RunRecovery(recoveryCtx, time.Second, 30*time.Second) })

	defer func() {
		// Graceful shutdown: stop background work, let in-flight callbacks
		// finish, then close the HTTP server.
		stopRecovery()
		bg.Wait()
		principal.wg.Wait()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		<-srvErr
		logger.Info("shutdown complete")
	}()

	docs := make([]docproc.Document, docsN)
	for i := range docs {
		docs[i] = docproc.Document{
			DocumentNo: fmt.Sprintf("INV-2026-%05d", i+1),
			Payload:    []byte(fmt.Sprintf(`{"invoice_no":"INV-2026-%05d","amount":%d}`, i+1, (i+1)*125000)),
		}
	}
	batchNo := fmt.Sprintf("BATCH-%d", time.Now().Unix())
	if _, err := svc.CreateBatch(ctx, batchNo, docs); err != nil {
		return err
	}

	for round := 1; ; round++ {
		if err := svc.ProcessBatch(ctx, batchNo); err != nil {
			return err
		}
		principal.wg.Wait() // all callbacks of this round delivered
		st, err := svc.GetBatchStatus(ctx, batchNo)
		if err != nil {
			return err
		}
		printStatus(round, st)
		if st.Done {
			break
		}
		// Wait for the backoff of the failed documents, then retry.
		for {
			n, err := svc.RetryFailed(ctx, batchNo)
			if err != nil {
				return err
			}
			if n > 0 || st.Counts[docproc.StatusPending] > 0 {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	m := svc.Metrics()
	out, _ := json.MarshalIndent(m, "", "  ")
	fmt.Printf("\nmetrics:\n%s\n", out)
	return nil
}

func printStatus(round int, st *docproc.BatchStatus) {
	fmt.Printf("round %d: %-11s pending=%-3d processing=%-3d success=%-3d failed=%-3d (retryable %d) done=%v\n",
		round, st.State, st.Counts[docproc.StatusPending], st.Counts[docproc.StatusProcessing],
		st.Counts[docproc.StatusSuccess], st.Counts[docproc.StatusFailed], st.Retryable, st.Done)
}

// simPrincipal simulates the external Principal API.
type simPrincipal struct {
	url      string
	failRate float64
	dupRate  float64
	http     *http.Client
	log      *slog.Logger

	mu  sync.Mutex // guards rng
	rng *rand.Rand

	wg sync.WaitGroup // pending callback deliveries
}

func (p *simPrincipal) roll() (submitFail, callbackFail, dup bool, delay time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rng.Float64() < p.failRate/2, p.rng.Float64() < p.failRate, p.rng.Float64() < p.dupRate,
		time.Duration(p.rng.IntN(20)) * time.Millisecond
}

func (p *simPrincipal) Submit(ctx context.Context, doc docproc.Document) error {
	submitFail, cbFail, dup, delay := p.roll()
	select { // network latency
	case <-time.After(delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if submitFail {
		return errors.New("principal: 503 service unavailable")
	}
	status, msg := "SUCCESS", "accepted by principal"
	if cbFail {
		status, msg = "FAILED", "principal validation error"
	}
	body, _ := json.Marshal(map[string]string{
		"callback_id": fmt.Sprintf("cb-%s-%d", doc.ID, doc.AttemptCount),
		"document_id": doc.ID,
		"status":      status,
		"message":     msg,
	})
	deliveries := 1
	if dup {
		deliveries = 2
	}
	for range deliveries {
		p.wg.Go(func() { p.post(body) }) // asynchronous callback
	}
	return nil
}

func (p *simPrincipal) post(body []byte) {
	resp, err := p.http.Post(p.url, "application/json", bytes.NewReader(body))
	if err != nil {
		p.log.Error("callback delivery failed", "err", err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		p.log.Error("callback rejected", "status", resp.StatusCode)
	}
}
