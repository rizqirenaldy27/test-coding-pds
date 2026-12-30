package docproc

import "errors"

// Sentinel errors. Callers should match them with errors.Is because every
// error returned by this package is wrapped with context (%w).
var (
	ErrInvalidInput       = errors.New("docproc: invalid input")
	ErrInvalidCallback    = errors.New("docproc: invalid callback")
	ErrBatchNotFound      = errors.New("docproc: batch not found")
	ErrBatchAlreadyExists = errors.New("docproc: batch already exists")
	ErrDocumentNotFound   = errors.New("docproc: document not found")

	// ErrNotClaimable means the document is not PENDING (or has exhausted its
	// attempts): it is SUCCESS, being processed by another worker, or FAILED.
	// ProcessDocument treats it as a non-fatal skip.
	ErrNotClaimable = errors.New("docproc: document not claimable")

	// ErrSubmitFailed means the Principal rejected the request or it could
	// not be delivered. The document has been marked FAILED.
	ErrSubmitFailed = errors.New("docproc: submit to principal failed")

	// ErrSubmitTimeout means the per-request timeout elapsed.
	ErrSubmitTimeout = errors.New("docproc: submit to principal timed out")

	// ErrLeaseExpired is stored as LastError for documents recovered from a
	// PROCESSING state that lasted longer than the lease timeout.
	ErrLeaseExpired = errors.New("docproc: processing lease expired")
)

// PrincipalError is stored as LastError when the Principal reports a FAILED
// result through a callback.
type PrincipalError struct {
	CallbackID string
	Message    string
}

func (e *PrincipalError) Error() string {
	if e.Message == "" {
		return "principal reported FAILED (callback " + e.CallbackID + ")"
	}
	return "principal reported FAILED (callback " + e.CallbackID + "): " + e.Message
}
