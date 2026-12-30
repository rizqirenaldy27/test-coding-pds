package docproc

import (
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"strings"
)

const maxCallbackBody = 64 << 10 // 64 KiB is plenty for a callback

// callbackPayload is the JSON body the Principal posts.
type callbackPayload struct {
	CallbackID string `json:"callback_id"`
	DocumentID string `json:"document_id"`
	Status     string `json:"status"`
	Message    string `json:"message"`
}

type callbackResponse struct {
	CallbackID string          `json:"callback_id,omitempty"`
	Outcome    CallbackOutcome `json:"outcome,omitempty"`
	Error      string          `json:"error,omitempty"`
}

// CallbackHandler returns an http.Handler for POST callbacks from the
// Principal.
//
//	200 OK                     applied, ignored (e.g. late FAILED) or duplicate:
//	                           the callback is durably handled, the Principal
//	                           must NOT retry it
//	400 Bad Request            malformed JSON or invalid fields
//	404 Not Found              unknown document_id
//	405 Method Not Allowed     anything but POST
//	413 Content Too Large      body above 64 KiB
//	415 Unsupported Media Type Content-Type is not application/json
//	500 Internal Server Error  storage failure: the Principal SHOULD retry,
//	                           which is safe because callbacks are idempotent
func CallbackHandler(s *Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, callbackResponse{Error: "method not allowed"})
			return
		}
		if ct := r.Header.Get("Content-Type"); ct != "" {
			mt, _, err := mime.ParseMediaType(ct)
			if err != nil || mt != "application/json" {
				writeJSON(w, http.StatusUnsupportedMediaType, callbackResponse{Error: "content type must be application/json"})
				return
			}
		}

		var p callbackPayload
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCallbackBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&p); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeJSON(w, http.StatusRequestEntityTooLarge, callbackResponse{Error: "body too large"})
				return
			}
			writeJSON(w, http.StatusBadRequest, callbackResponse{Error: "invalid JSON body"})
			return
		}

		cb := CallbackRequest{
			CallbackID: p.CallbackID,
			DocumentID: p.DocumentID,
			Status:     DocStatus(strings.ToUpper(strings.TrimSpace(p.Status))),
			Message:    p.Message,
		}
		outcome, err := s.HandleCallbackOutcome(r.Context(), cb)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, callbackResponse{CallbackID: cb.CallbackID, Outcome: outcome})
		case errors.Is(err, ErrInvalidCallback):
			writeJSON(w, http.StatusBadRequest, callbackResponse{CallbackID: cb.CallbackID, Error: err.Error()})
		case errors.Is(err, ErrDocumentNotFound):
			writeJSON(w, http.StatusNotFound, callbackResponse{CallbackID: cb.CallbackID, Error: "document not found"})
		default:
			s.log.ErrorContext(r.Context(), "callback failed", "callback_id", cb.CallbackID, "err", err)
			writeJSON(w, http.StatusInternalServerError, callbackResponse{CallbackID: cb.CallbackID, Error: "internal error"})
		}
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
