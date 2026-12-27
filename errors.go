package flow

import (
	"cmp"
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
	// Status is 0 for an error inside a stream, which has no RequestID and no Limits either.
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
	if e.Status != 0 {
		code = fmt.Sprintf("%d %s", e.Status, code)
	}
	return fmt.Sprintf("flow: %s: %s", code, e.Message)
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

// StreamClosedError says that the service closed the stream. After 4400 and 4401 the client does
// not connect again.
type StreamClosedError struct {
	Code   int
	Reason string
	// retryAfterMS is the one of the last error before the close.
	retryAfterMS *int64
}

func (e *StreamClosedError) Error() string {
	return fmt.Sprintf("flow: the service closed the stream with %d: %s", e.Code, cmp.Or(e.Reason, "no reason"))
}
