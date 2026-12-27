package flow

import (
	"compress/flate"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const redacted = "flow.Key(redacted)"

var (
	keyPattern     = regexp.MustCompile(`^[\x21-\x7e]+$`)
	secondsPattern = regexp.MustCompile(`^[0-9]{1,9}$`)
	limitPattern   = regexp.MustCompile(`^[0-9]{1,16}$`)
)

// Key is an API key. It never shows its text. It is only for servers.
type Key struct {
	// A function, because fmt prints the text of a private field of another struct.
	secret func() string
}

// NewKey refuses anything but visible ASCII without spaces.
func NewKey(secret string) (Key, error) {
	if !keyPattern.MatchString(secret) {
		return Key{}, &ArgumentError{"the key must be visible ASCII without spaces"}
	}
	return Key{func() string { return secret }}, nil
}

// String shows no key.
func (Key) String() string { return redacted }

// GoString shows no key.
func (Key) GoString() string { return redacted }

// Format shows no key with any verb.
func (Key) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, redacted) }

// get reads one JSON object. The deadline covers every attempt and wait.
func (c *Client) get(ctx context.Context, path string, values url.Values) (fields, Limits, error) {
	address := c.config.BaseURL + path
	if len(values) > 0 {
		address += "?" + values.Encode()
	}
	var body any
	var limits Limits
	err := c.retry(ctx, func(ctx context.Context) (err error) {
		body, limits, err = c.once(ctx, address)
		return err
	})
	if err != nil {
		return fields{}, Limits{}, err
	}
	return readFields(body, "answer", new(error)), limits, nil
}

func (c *Client) retry(ctx context.Context, try func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.config.Deadline)
	defer cancel()
	end, _ := ctx.Deadline()
	for attempt := 1; ; attempt++ {
		if err := stopped(ctx); err != nil {
			return err
		}
		failure := try(ctx)
		if failure == nil {
			return nil
		}
		if _, ok := failure.(*TransportError); ok {
			if err := stopped(ctx); err != nil {
				return err
			}
		}
		wait, again := c.plan(failure, attempt)
		// The caller learns the real reason now instead of a deadline later.
		if !again || attempt >= c.config.Attempts || time.Until(end) <= wait {
			return failure
		}
		sleep(ctx, wait)
	}
}

// plan says if a failure can be tried again, and after which wait.
func (c *Client) plan(failure error, attempt int) (time.Duration, bool) {
	switch failure := failure.(type) {
	case *TransportError:
	case *ProtocolError:
		return c.wait(attempt), failure.Retryable
	case *APIError:
		return c.waitOr(failure.RetryAfterMS, attempt), failure.Retryable
	case *StreamClosedError:
		switch failure.Code {
		case closeBadRequest, closeUnauthorized:
			return 0, false
		case closeTooMany:
			if failure.retryAfterMS == nil {
				return time.Minute, true
			}
			return c.waitOr(failure.retryAfterMS, attempt), true
		}
	default:
		return 0, false
	}
	return c.wait(attempt), true
}

func (c *Client) waitOr(ms *int64, attempt int) time.Duration {
	if ms == nil {
		return c.wait(attempt)
	}
	return time.Duration(min(*ms, math.MaxInt64/int64(time.Millisecond))) * time.Millisecond
}

func sleep(ctx context.Context, wait time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(wait):
	}
}

// stopped looks at the clock too: a connection can see the deadline before the context does.
func stopped(ctx context.Context) error {
	err := ctx.Err()
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("flow: the read was cancelled: %w", err)
	}
	if end, ok := ctx.Deadline(); err != nil || ok && !time.Now().Before(end) {
		return &DeadlineExceededError{}
	}
	return nil
}

// wait is random between MinWait and a bound that doubles with each attempt up to MaxWait.
func (c *Client) wait(attempt int) time.Duration {
	bound := min(c.config.MinWait, c.config.MaxWait)
	least := bound
	for range attempt {
		if bound > c.config.MaxWait/2 {
			bound = c.config.MaxWait
			break
		}
		bound *= 2
	}
	return least + rand.N(bound-least+1)
}

func (c *Client) once(ctx context.Context, address string) (any, Limits, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, Limits{}, &ArgumentError{"the address is not valid"}
	}
	request.Header = c.header()
	response, err := c.http.Do(request)
	if err != nil {
		return nil, Limits{}, transportError(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, Limits{}, c.refusal(response)
	}
	body, err := c.body(response)
	if err != nil {
		return nil, Limits{}, err
	}
	value, err := decodeJSON(body)
	return value, readLimits(response.Header), err
}

func (c *Client) header() http.Header {
	return http.Header{
		"Authorization": {"Bearer " + c.key.secret()},
		"Accept":        {"application/json"},
		"User-Agent":    {"flow-go/" + Version},
	}
}

func transportError(err error) error {
	if outer, ok := errors.AsType[*url.Error](err); ok {
		err = outer.Err
	}
	return &TransportError{err}
}

func (c *Client) body(response *http.Response) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(nil, response.Body, c.config.MaxBodyBytes))
	if err != nil {
		return nil, bodyError(err)
	}
	return body, nil
}

// refusal reads the error of an answer that is not the wanted one.
func (c *Client) refusal(response *http.Response) error {
	body, err := c.body(response)
	if err != nil {
		return err
	}
	return apiError(response, body)
}

func bodyError(err error) error {
	if large, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &ProtocolError{Message: fmt.Sprintf("the answer exceeds %d bytes", large.Limit)}
	}
	_, corrupt := errors.AsType[flate.CorruptInputError](err)
	if corrupt || errors.Is(err, gzip.ErrHeader) || errors.Is(err, gzip.ErrChecksum) {
		return &ProtocolError{Message: "the answer has a broken content encoding"}
	}
	return &TransportError{err}
}

func apiError(response *http.Response, body []byte) error {
	limits := readLimits(response.Header)
	header := retryAfterMS(response.Header.Get("Retry-After"))
	value, err := decodeJSON(body)
	answer := readFields(value, "answer", &err)
	failure := readError(answer.child("error"))
	failure.Status, failure.RequestID, failure.Limits = response.StatusCode, answer.text("request_id"), limits
	if err != nil {
		return &APIError{
			Status:       response.StatusCode,
			Message:      "the answer is not an error of Flow",
			Retryable:    slices.Contains([]int{429, 502, 503, 504}, response.StatusCode),
			RetryAfterMS: header,
			Details:      map[string]any{},
			RequestID:    response.Header.Get("X-Request-Id"),
			Limits:       limits,
		}
	}
	if failure.RetryAfterMS == nil {
		failure.RetryAfterMS = header
	}
	return failure
}

func readError(f fields) *APIError {
	return &APIError{
		Code:         f.text("code"),
		Message:      f.text("message"),
		Retryable:    f.boolean("retryable"),
		RetryAfterMS: orNull(f, "retry_after_ms", fields.integer),
		Details:      f.child("details").values,
	}
}

func retryAfterMS(header string) *int64 {
	header = strings.TrimSpace(header)
	if secondsPattern.MatchString(header) {
		seconds, _ := strconv.ParseInt(header, 10, 64)
		return new(seconds * 1000)
	}
	moment, err := http.ParseTime(header)
	if err != nil {
		return nil
	}
	return new(max(0, time.Until(moment).Milliseconds()))
}

func readLimits(header http.Header) Limits {
	number := func(name string) *int64 {
		values := header.Values(name)
		if len(values) != 1 || !limitPattern.MatchString(values[0]) {
			return nil
		}
		value, _ := strconv.ParseInt(values[0], 10, 64)
		return &value
	}
	return Limits{
		RateLimit:      number("X-RateLimit-Limit"),
		RateRemaining:  number("X-RateLimit-Remaining"),
		RateResetS:     number("X-RateLimit-Reset"),
		QuotaLimit:     number("X-Quota-Limit"),
		QuotaRemaining: number("X-Quota-Remaining"),
		QuotaResetMS:   number("X-Quota-Reset-Ms"),
	}
}
