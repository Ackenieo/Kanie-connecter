package contracts

import (
	"errors"
	"fmt"
)

// Code is a stable, wire-visible error code.
type Code string

const (
	CodeInvalidArgument Code = "invalid_argument"
	CodeUnauthenticated Code = "unauthenticated"
	CodeDenied          Code = "denied"
	CodeNotFound        Code = "not_found"
	CodeConflict        Code = "conflict"
	CodeQuotaExceeded   Code = "quota_exceeded"
	CodeLeaseLost       Code = "lease_lost"
	CodeCancelled       Code = "cancelled"
	CodeInternal        Code = "internal"

	// CodeMachineOffline: target was offline; the request was NOT delivered.
	CodeMachineOffline Code = "machine_offline"
	// CodeUnavailable: the request was NOT delivered (e.g. broker overloaded,
	// send failed before the frame left). Safe to retry.
	CodeUnavailable Code = "unavailable"
	// CodeOutcomeUnknown: the request WAS delivered but no result arrived
	// before the deadline. Side effects may or may not have happened.
	// MUST NOT be retried automatically. See docs/adr/0003.
	CodeOutcomeUnknown Code = "outcome_unknown"
)

// Retryable reports whether a caller may automatically retry. Only codes that
// guarantee non-delivery are retryable.
func (c Code) Retryable() bool {
	return c == CodeUnavailable || c == CodeMachineOffline
}

// Error is the error type carried on the wire and across module boundaries.
type Error struct {
	Code    Code              `json:"code"`
	Message string            `json:"message"`
	Details map[string]string `json:"details,omitempty"`
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

// Errorf builds an *Error.
func Errorf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// CodeOf extracts the Code of err; nil -> "", non-contract errors -> internal.
func CodeOf(err error) Code {
	if err == nil {
		return ""
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return CodeInternal
}

// IsCode reports whether err carries code.
func IsCode(err error, code Code) bool { return err != nil && CodeOf(err) == code }
