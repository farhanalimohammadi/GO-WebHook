package domain

import (
	"errors"
	"fmt"
)

// ErrorCode classifies domain errors without leaking transport or storage details.
type ErrorCode string

const (
	CodeInvalidInput    ErrorCode = "INVALID_INPUT"
	CodeNotFound        ErrorCode = "NOT_FOUND"
	CodeConflict        ErrorCode = "CONFLICT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeRateLimited     ErrorCode = "RATE_LIMITED"
	CodeUnavailable     ErrorCode = "UNAVAILABLE"
	CodeSecurityBlocked ErrorCode = "SECURITY_BLOCKED"
	CodeInternal        ErrorCode = "INTERNAL"
)

// Error is the canonical domain error carrying a safe client message and optional wrapped cause.
type Error struct {
	Code    ErrorCode
	Message string
	Err     error
}

// NewError creates a structured domain Error.
func NewError(code ErrorCode, message string, err error) *Error {
	return &Error{
		Code:    code,
		Message: message,
		Err:     err,
	}
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is allows errors.Is(err, &domain.Error{Code: domain.CodeNotFound}) matching by code.
func (e *Error) Is(target error) bool {
	var t *Error
	if !errors.As(target, &t) {
		return false
	}
	return t.Code != "" && e.Code == t.Code
}

// CodeOf extracts the ErrorCode from err, defaulting to CodeInternal for unknown errors.
func CodeOf(err error) ErrorCode {
	if err == nil {
		return ""
	}
	var domErr *Error
	if errors.As(err, &domErr) {
		return domErr.Code
	}
	return CodeInternal
}

func InvalidInput(msg string, err error) *Error {
	return NewError(CodeInvalidInput, msg, err)
}

func NotFound(msg string, err error) *Error {
	return NewError(CodeNotFound, msg, err)
}

func Conflict(msg string, err error) *Error {
	return NewError(CodeConflict, msg, err)
}

func Unauthorized(msg string, err error) *Error {
	return NewError(CodeUnauthorized, msg, err)
}

func RateLimited(msg string, err error) *Error {
	return NewError(CodeRateLimited, msg, err)
}

func Unavailable(msg string, err error) *Error {
	return NewError(CodeUnavailable, msg, err)
}

func SecurityBlocked(msg string, err error) *Error {
	return NewError(CodeSecurityBlocked, msg, err)
}

func Internal(msg string, err error) *Error {
	return NewError(CodeInternal, msg, err)
}
