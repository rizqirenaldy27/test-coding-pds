package docproc

import "sync/atomic"

// metrics holds per-Service counters. They are atomic so they can be read
// while workers are running. They are also the "side effects" asserted by
// the idempotency tests: a duplicate callback must not increment
// CallbacksApplied twice.
type metrics struct {
	submitTotal        atomic.Int64
	submitAccepted     atomic.Int64
	submitFailed       atomic.Int64
	submitTimeouts     atomic.Int64
	claimsSkipped      atomic.Int64
	claimsReleased     atomic.Int64
	callbacksApplied   atomic.Int64
	callbacksIgnored   atomic.Int64
	callbacksDuplicate atomic.Int64
	retriesScheduled   atomic.Int64
	leasesRecovered    atomic.Int64
}

// MetricsSnapshot is a point-in-time copy of the Service counters.
type MetricsSnapshot struct {
	SubmitTotal        int64
	SubmitAccepted     int64
	SubmitFailed       int64
	SubmitTimeouts     int64
	ClaimsSkipped      int64
	ClaimsReleased     int64
	CallbacksApplied   int64
	CallbacksIgnored   int64
	CallbacksDuplicate int64
	RetriesScheduled   int64
	LeasesRecovered    int64
}

func (m *metrics) snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		SubmitTotal:        m.submitTotal.Load(),
		SubmitAccepted:     m.submitAccepted.Load(),
		SubmitFailed:       m.submitFailed.Load(),
		SubmitTimeouts:     m.submitTimeouts.Load(),
		ClaimsSkipped:      m.claimsSkipped.Load(),
		ClaimsReleased:     m.claimsReleased.Load(),
		CallbacksApplied:   m.callbacksApplied.Load(),
		CallbacksIgnored:   m.callbacksIgnored.Load(),
		CallbacksDuplicate: m.callbacksDuplicate.Load(),
		RetriesScheduled:   m.retriesScheduled.Load(),
		LeasesRecovered:    m.leasesRecovered.Load(),
	}
}
