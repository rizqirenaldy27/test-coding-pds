package docproc

import (
	"math"
	"math/rand/v2"
	"sync"
	"time"
)

// ExponentialBackoff returns a BackoffFunc with exponential growth and
// "equal jitter": for attempt n the raw delay is base*2^(n-1) capped at max,
// and the returned delay is uniformly distributed in [raw/2, raw].
//
// Equal jitter keeps a minimum wait (raw/2) while still spreading retries of
// many documents that failed at the same moment, avoiding a thundering herd
// on the Principal.
//
// rng may be nil (a randomly seeded generator is used). Pass a seeded
// generator for deterministic tests. The returned function is safe for
// concurrent use.
func ExponentialBackoff(base, max time.Duration, rng *rand.Rand) BackoffFunc {
	if rng == nil {
		rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	var mu sync.Mutex // *rand.Rand is not safe for concurrent use
	return func(attempt int) time.Duration {
		if base <= 0 || attempt <= 0 {
			return 0
		}
		raw := base
		for i := 1; i < attempt; i++ {
			if (max > 0 && raw >= max) || raw > math.MaxInt64/2 {
				break // capped, or doubling would overflow
			}
			raw *= 2
		}
		if max > 0 && raw > max {
			raw = max
		}
		half := raw / 2
		mu.Lock()
		jitter := time.Duration(rng.Int64N(int64(raw-half) + 1))
		mu.Unlock()
		return half + jitter
	}
}

// NextRetryAt computes when a document that just failed its attempt-th
// attempt may be retried. Zero means "immediately".
func NextRetryAt(now time.Time, attempt int, backoff BackoffFunc) time.Time {
	if backoff == nil {
		return time.Time{}
	}
	d := backoff(attempt)
	if d <= 0 {
		return time.Time{}
	}
	return now.Add(d)
}
