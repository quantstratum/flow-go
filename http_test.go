package flow_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quantstratum/flow-go"
)

const goodMarkets = `{"meta":{"request_id":"r","generated_ms":1,"source":"public","calculation":null},"catalog_ms":1,"markets":[]}`

func flowError(code string, retryable bool, retryAfterMS string) string {
	return fmt.Sprintf(`{"request_id":"r","error":{"code":%q,"message":"m","retryable":%t,"retry_after_ms":%s,"details":{"reset_ms":5}}}`,
		code, retryable, retryAfterMS)
}

// script gives its answers in order and fails the test on a request more. Run it in a bubble.
func script(t *testing.T, config flow.Config, replies ...any) (*flow.Client, *int) {
	t.Helper()
	calls := new(int)
	return newClient(t, config, func(*http.Request) (*http.Response, error) {
		if *calls == len(replies) {
			t.Fatal("a request too many")
		}
		*calls++
		switch reply := replies[*calls-1].(type) {
		case error:
			return nil, reply
		case *http.Response:
			return reply, nil
		default:
			panic("not an answer")
		}
	}), calls
}

func withHeader(response *http.Response, name, value string) *http.Response {
	response.Header.Set(name, value)
	return response
}

func TestAPassingFailureIsTriedAgain(t *testing.T) {
	for _, reply := range []any{
		answer(429, ""), answer(502, ""), answer(503, ""), answer(504, ""), errors.New("down"), answer(200, "<html>"),
	} {
		synctest.Test(t, func(t *testing.T) {
			c, calls := script(t, flow.Config{}, reply, answer(200, goodMarkets))
			start := time.Now()
			if _, err := c.Markets(t.Context()); err != nil {
				t.Fatal(err)
			}
			compare(t, "the requests", *calls, 2)
			if wait := time.Since(start); wait < 500*time.Millisecond || wait > time.Second {
				t.Errorf("the first wait is %v", wait)
			}
		})
	}
}

func TestAnyOtherStatusIsAnErrorAtOnce(t *testing.T) {
	for _, status := range []int{204, 302, 400, 401, 403, 404, 410, 413, 500} {
		c, calls := script(t, flow.Config{}, withHeader(answer(status, "why"), "Location", "https://elsewhere.test/"))
		_, err := c.Markets(t.Context())
		failure, ok := errors.AsType[*flow.APIError](err)
		if !ok || failure.Status != status || failure.Retryable || failure.Code != "" || *calls != 1 {
			t.Errorf("%d: the error is %v after %d requests", status, err, *calls)
		}
	}
}

func TestAttemptsAreBoundedAndTheWaitsGrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := errors.New("down")
		var times []time.Time
		c := newClient(t, flow.Config{Deadline: time.Hour, Attempts: 12}, func(*http.Request) (*http.Response, error) {
			times = append(times, time.Now())
			return nil, down
		})
		_, err := c.Markets(t.Context())
		if _, ok := errors.AsType[*flow.TransportError](err); !ok || !errors.Is(err, down) {
			t.Fatalf("the error is %v", err)
		}
		compare(t, "the requests", len(times), 12)
		most := 500 * time.Millisecond
		for i := range times[1:] {
			most = min(2*most, 30*time.Second)
			if wait := times[i+1].Sub(times[i]); wait < 500*time.Millisecond || wait > most {
				t.Errorf("wait %d is %v, want at most %v", i, wait, most)
			}
		}
	})
	synctest.Test(t, func(t *testing.T) {
		down := errors.New("down")
		c, calls := script(t, flow.Config{}, down, down, down, down)
		_, _ = c.Markets(t.Context())
		compare(t, "the requests by default", *calls, 4)
	})
}

func TestAWaitPastTheDeadlineGivesTheReasonAtOnce(t *testing.T) {
	for _, reply := range []*http.Response{
		withHeader(answer(429, ""), "Retry-After", "3600"),
		withHeader(answer(429, ""), "Retry-After", "Fri, 31 Dec 2100 00:00:00 GMT"),
		answer(429, flowError("rate_limited", true, "9007199254740991")),
	} {
		synctest.Test(t, func(t *testing.T) {
			c, calls := script(t, flow.Config{}, reply)
			start := time.Now()
			_, err := c.Markets(t.Context())
			failure, ok := errors.AsType[*flow.APIError](err)
			if !ok || *calls != 1 || failure.RetryAfterMS == nil || *failure.RetryAfterMS < 3_600_000 {
				t.Fatalf("the error is %v after %d requests", err, *calls)
			}
			compare(t, "the wait", time.Since(start), time.Duration(0))
		})
	}
}

func TestRetryAfterIsRespected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		date := time.Now().Add(5 * time.Second).UTC().Format(http.TimeFormat)
		c, _ := script(t, flow.Config{},
			withHeader(answer(503, ""), "Retry-After", "1"),
			withHeader(answer(503, ""), "Retry-After", date),
			withHeader(answer(503, flowError("unavailable", true, "7")), "Retry-After", "3600"),
			answer(200, goodMarkets))
		start := time.Now()
		if _, err := c.Markets(t.Context()); err != nil {
			t.Fatal(err)
		}
		compare(t, "the waits", time.Since(start), 5*time.Second+7*time.Millisecond)
	})
}

func TestTheBodyDecidesThatAnErrorIsFinal(t *testing.T) {
	c, calls := script(t, flow.Config{}, answer(429, flowError("quota_exceeded", false, "null")))
	_, err := c.Markets(t.Context())
	failure, ok := errors.AsType[*flow.APIError](err)
	if !ok || *calls != 1 {
		t.Fatalf("the error is %v after %d requests", err, *calls)
	}
	compare(t, "the details", failure.Details, map[string]any{"reset_ms": json.Number("5")})
	compare(t, "the request", failure.RequestID, "r")
}

func TestAnAbsentOrInvalidLimitIsNil(t *testing.T) {
	reply := withHeader(answer(200, goodMarkets), "X-RateLimit-Limit", "5")
	reply.Header.Set("X-RateLimit-Remaining", "-1")
	reply.Header.Set("X-Quota-Limit", "many")
	c, _ := script(t, flow.Config{}, reply)
	list, err := c.Markets(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	compare(t, "the limits", list.Limits, flow.Limits{RateLimit: new(int64(5))})
}

// hang answers nothing until the request ends.
func hang(request *http.Request) (*http.Response, error) {
	<-request.Context().Done()
	return nil, request.Context().Err()
}

func TestTheDeadlineStopsARead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t, flow.Config{}, hang)
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for ctx, want := range map[context.Context]time.Duration{t.Context(): time.Minute, short: time.Second} {
			start := time.Now()
			_, err := c.Markets(ctx)
			if _, ok := errors.AsType[*flow.DeadlineExceededError](err); !ok || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("the error is %v", err)
			}
			if wait := time.Since(start); wait > want {
				t.Errorf("the read took %v, want %v", wait, want)
			}
		}
	})
}

func TestACancellationStopsARequestAndAWait(t *testing.T) {
	refuse := func(*http.Request) (*http.Response, error) {
		return answer(503, flowError("unavailable", true, "20000")), nil
	}
	for name, handler := range map[string]transport{"request": hang, "wait": refuse} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newClient(t, flow.Config{}, handler)
				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(time.Second, cancel)
				start := time.Now()
				_, err := c.Markets(ctx)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("the error is %v", err)
				}
				compare(t, "the time", time.Since(start), time.Second)
			})
		})
	}
}

func serve(t *testing.T, config flow.Config, handler http.HandlerFunc) *flow.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	config.BaseURL = server.URL + "/api/v1/"
	return newClient(t, config, nil)
}

func TestARedirectIsNotFollowed(t *testing.T) {
	var calls atomic.Int32
	c := serve(t, flow.Config{}, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	})
	_, err := c.Markets(t.Context())
	failure, ok := errors.AsType[*flow.APIError](err)
	if !ok || failure.Status != http.StatusTemporaryRedirect || calls.Load() != 1 {
		t.Fatalf("the error is %v after %d requests", err, calls.Load())
	}
}

func zipped(text string) []byte {
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	_, _ = writer.Write([]byte(text))
	_ = writer.Close()
	return buffer.Bytes()
}

func TestTheSizeLimitIsAfterDecompression(t *testing.T) {
	padded := goodMarkets + strings.Repeat(" ", 1000-len(goodMarkets))
	broken := zipped(padded)
	broken[len(broken)-5] ^= 1 // The checksum.
	for name, test := range map[string]struct {
		body []byte
		want string
	}{
		"at the limit":   {zipped(padded), ""},
		"past the limit": {zipped(padded + " "), "exceeds 1000 bytes"},
		"broken":         {broken, "content encoding"},
		"not gzip":       {[]byte(padded), "content encoding"},
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			c := serve(t, flow.Config{MaxBodyBytes: 1000}, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Encoding", "gzip")
				_, _ = w.Write(test.body)
			})
			_, err := c.Markets(t.Context())
			failure, ok := errors.AsType[*flow.ProtocolError](err)
			if test.want == "" && err != nil ||
				test.want != "" && (!ok || failure.Retryable || !strings.Contains(failure.Message, test.want)) {
				t.Errorf("the error is %v", err)
			}
			compare(t, "the requests", calls.Load(), int32(1))
		})
	}
}

func TestACutBodyIsATransportError(t *testing.T) {
	c := serve(t, flow.Config{Attempts: 1}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = w.Write([]byte(goodMarkets))
	})
	_, err := c.Markets(t.Context())
	if _, ok := errors.AsType[*flow.TransportError](err); !ok {
		t.Fatalf("the error is %v", err)
	}
}

func TestTheKeyIsNeverShown(t *testing.T) {
	key, err := flow.NewKey(exampleKey)
	if err != nil {
		t.Fatal(err)
	}
	c, sent := recorded(t, "{}")
	_, protocol := c.Markets(t.Context())
	down := newClient(t, flow.Config{BaseURL: "http://127.0.0.1:1", Attempts: 1}, nil)
	_, transport := down.Markets(t.Context())
	private := struct {
		key    flow.Key
		client *flow.Client
		copied flow.Client
	}{key, c, *c}
	for _, value := range []any{key, &key, c, *c, private, &private, protocol, transport, (*sent)[0].URL} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%t"} {
			text := fmt.Sprintf(verb, value)
			if strings.Contains(text, exampleKey) || strings.Contains(strings.ToLower(text), fmt.Sprintf("%x", exampleKey)) {
				t.Errorf("%s of %T shows the key: %s", verb, value, text)
			}
		}
		text, _ := json.Marshal(value)
		if strings.Contains(string(text), exampleKey) {
			t.Errorf("the JSON of %T shows the key", value)
		}
	}
	compare(t, "the text", key.String()+key.GoString(), "flow.Key(redacted)flow.Key(redacted)")
	compare(t, "the text", c.String()+c.GoString(), strings.Repeat("flow.Client(https://flow.quantstratum.com/api/v1)", 2))
}

func TestABrokenKeyIsRefusedWithoutShowingIt(t *testing.T) {
	for _, secret := range []string{"", "secret\r\nX: y", "secret key", "secret\n", "secret\u00e9", "secret\x7f"} {
		_, err := flow.NewKey(secret)
		if !isArgument(err) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: the error is %v", secret, err)
		}
	}
	if _, err := flow.NewClient(flow.Key{}, flow.Config{}); !isArgument(err) {
		t.Errorf("the error is %v", err)
	}
}

func TestTheConfigIsChecked(t *testing.T) {
	key, err := flow.NewKey(exampleKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, address := range []string{
		"http://flow.test", "ftp://flow.test", "https://user:hidden@flow.test", "https://flow.test?k=hidden",
		"https://flow.test?", "https://flow.test#hidden", "https:", "flow.test", "http://127.0.0.1.flow.test",
		"http://localhost@flow.test", "https://user:hidden@flow.test:port",
	} {
		_, err := flow.NewClient(key, flow.Config{BaseURL: address})
		if !isArgument(err) || !strings.Contains(err.Error(), "base address") || strings.Contains(err.Error(), "hidden") {
			t.Errorf("%s: the error is %v", address, err)
		}
	}
	for _, address := range []string{"http://localhost:1", "http://127.0.0.1:1/api", "http://[::1]:1", "https://flow.test"} {
		if _, err := flow.NewClient(key, flow.Config{BaseURL: address}); err != nil {
			t.Errorf("%s: the error is %v", address, err)
		}
	}
	for _, config := range []flow.Config{
		{Deadline: -1}, {Attempts: -1}, {MinWait: -1}, {MaxWait: -1}, {MaxBodyBytes: -1},
	} {
		if _, err := flow.NewClient(key, config); !isArgument(err) {
			t.Errorf("%+v: the error is %v", config, err)
		}
	}
}
