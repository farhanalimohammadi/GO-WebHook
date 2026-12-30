package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) {
	code := domain.CodeOf(err)
	status := httpStatusForCode(code)

	msg := "internal server error"
	var domErr *domain.Error
	if errors.As(err, &domErr) && code != domain.CodeInternal {
		msg = domErr.Message
	}

	if status >= http.StatusInternalServerError {
		log.ErrorContext(r.Context(), "internal error handling http request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Any("error", err),
		)
	}

	writeJSON(w, status, errorEnvelope{
		Error: errorBody{
			Code:      string(code),
			Message:   msg,
			RequestID: requestIDFromContext(r.Context()),
		},
	})
}

func httpStatusForCode(code domain.ErrorCode) int {
	switch code {
	case domain.CodeInvalidInput:
		return http.StatusBadRequest
	case domain.CodeUnauthorized:
		return http.StatusUnauthorized
	case domain.CodeSecurityBlocked:
		return http.StatusForbidden
	case domain.CodeNotFound:
		return http.StatusNotFound
	case domain.CodeConflict:
		return http.StatusConflict
	case domain.CodeRateLimited:
		return http.StatusTooManyRequests
	case domain.CodeUnavailable:
		return http.StatusServiceUnavailable
	case domain.CodeInternal:
		return http.StatusInternalServerError
	default:
		return http.StatusInternalServerError
	}
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return domain.InvalidInput("request body exceeds maximum allowed size", err)
		}
		if errors.Is(err, io.EOF) {
			return domain.InvalidInput("request body must not be empty", err)
		}
		return domain.InvalidInput("invalid JSON request body", err)
	}

	// Reject trailing garbage after the first JSON value.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return domain.InvalidInput("request body must contain a single JSON object", err)
	}
	return nil
}
