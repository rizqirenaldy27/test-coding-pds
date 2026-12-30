package docproc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// failingRepo makes ApplyCallback fail, to exercise the 500 path.
type failingRepo struct{ *MemoryRepository }

func (failingRepo) ApplyCallback(context.Context, CallbackRequest, time.Time, BackoffFunc) (CallbackOutcome, error) {
	return "", errors.New("connection refused")
}

func TestCallbackHandler(t *testing.T) {
	svc, _, _ := newTestService(t, newMockClient(acceptAll))
	b := mustCreateBatch(t, svc, "B-HTTP", 1)
	id := b.Documents[0].ID
	if err := svc.ProcessBatch(context.Background(), "B-HTTP"); err != nil {
		t.Fatal(err)
	}
	h := CallbackHandler(svc)

	body := func(cbID, status string) string {
		return `{"callback_id":"` + cbID + `","document_id":"` + id + `","status":"` + status + `","message":"m"}`
	}
	tests := []struct {
		name        string
		method      string
		contentType string
		body        string
		wantCode    int
		wantOutcome CallbackOutcome
	}{
		{"applied", http.MethodPost, "application/json", body("h1", "SUCCESS"), http.StatusOK, CallbackApplied},
		{"duplicate", http.MethodPost, "application/json", body("h1", "SUCCESS"), http.StatusOK, CallbackDuplicate},
		{"late failed ignored", http.MethodPost, "application/json; charset=utf-8", body("h2", "failed"), http.StatusOK, CallbackIgnored},
		{"wrong method", http.MethodGet, "", "", http.StatusMethodNotAllowed, ""},
		{"wrong content type", http.MethodPost, "text/plain", body("h3", "SUCCESS"), http.StatusUnsupportedMediaType, ""},
		{"malformed json", http.MethodPost, "application/json", `{"callback_id":`, http.StatusBadRequest, ""},
		{"unknown field", http.MethodPost, "application/json", `{"callback_id":"x","document_id":"` + id + `","status":"SUCCESS","extra":1}`, http.StatusBadRequest, ""},
		{"invalid status", http.MethodPost, "application/json", body("h4", "PENDING"), http.StatusBadRequest, ""},
		{"missing callback id", http.MethodPost, "application/json", body("", "SUCCESS"), http.StatusBadRequest, ""},
		{"unknown document", http.MethodPost, "application/json", `{"callback_id":"h5","document_id":"doc-404","status":"SUCCESS"}`, http.StatusNotFound, ""},
		{"body too large", http.MethodPost, "application/json", `{"callback_id":"` + strings.Repeat("a", maxCallbackBody) + `"}`, http.StatusRequestEntityTooLarge, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/callbacks", strings.NewReader(tt.body))
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.wantCode {
				t.Fatalf("code = %d, want %d (body %s)", rec.Code, tt.wantCode, rec.Body.String())
			}
			var resp callbackResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("response is not JSON: %v", err)
			}
			if resp.Outcome != tt.wantOutcome {
				t.Fatalf("outcome = %q, want %q", resp.Outcome, tt.wantOutcome)
			}
		})
	}

	t.Run("storage failure is 500", func(t *testing.T) {
		svc := NewService(failingRepo{NewMemoryRepository()}, newMockClient(acceptAll))
		req := httptest.NewRequest(http.MethodPost, "/callbacks", strings.NewReader(`{"callback_id":"x","document_id":"d","status":"SUCCESS"}`))
		rec := httptest.NewRecorder()
		CallbackHandler(svc).ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("code = %d, want 500", rec.Code)
		}
	})
}
