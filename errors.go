package flow

import (
	"context"
	"fmt"
)

// Limits is what the headers say of the limits of the key. Nil when a header is absent or wrong.
type Limits struct {
	RateLimit      *int64
	RateRemaining  *int64
	RateResetS     *int64
	QuotaLimit     *int64
	QuotaRemaining *int64
	QuotaResetMS   *int64
}

// ArgumentError is a wrong argument. No request was sent.
type ArgumentError struct{ Message string }

func (e *ArgumentError) Error() string { return "flow: " + e.Message }

// APIError says that the service refused the request or failed.
type APIError struct {
	Status int
	// Code is empty when the body is not an error of Flow, for example from a proxy. A code that
	// this version does not know arrives as it came.
	Code      string
	Message   string
	Retryable bool
	// RetryAfterMS is the least wait that the service asks for. Nil when it says none.
	RetryAfterMS *int64
	// Details holds its numbers as json.Number.
	Details   map[string]any
	RequestID string
	Limits    Limits
}

func (e *APIError) Error() string {
	code := e.Code
	if code == "" {
		code = "without a code"
	}
	return fmt.Sprintf("flow: %d %s: %s", e.Status, code, e.Message)
}

// ProtocolError is an answer that does not follow the contract. It is never an empty list.
type ProtocolError struct {
	Message string
	// Retryable is true only for a 200 that is not valid JSON.
	Retryable bool
}

func (e *ProtocolError) Error() string { return "flow: " + e.Message }

// TransportError says that the request got no complete answer.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return "flow: the request failed: " + e.Err.Error() }

// Unwrap gives the cause.
func (e *TransportError) Unwrap() error { return e.Err }

// DeadlineExceededError says that the total time of the call ran out, retries included. The time
// is the one of the client or the one of the context, whichever ends first.
type DeadlineExceededError struct{}

func (e *DeadlineExceededError) Error() string { return "flow: no answer before the deadline" }

// Unwrap gives context.DeadlineExceeded.
func (e *DeadlineExceededError) Unwrap() error { return context.DeadlineExceeded }
