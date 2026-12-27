package flow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"

	"github.com/quantstratum/flow-go"
)

var (
	tradesETH = flow.Subscription{Channel: flow.ChannelTrades, Market: "ETH"}
	bookETH   = flow.Subscription{Channel: flow.ChannelBook, Market: "ETH"}
)

// peer is the service at the other end of one connection.
type peer struct {
	t      *testing.T
	socket *websocket.Conn
}

func (p peer) want(want string) {
	p.t.Helper()
	_, got, err := p.socket.Read(p.t.Context())
	if err != nil {
		p.t.Errorf("no frame, want %s: %v", want, err)
		return
	}
	compare(p.t, "the frame of the client", parse[object](p.t, string(got)), parse[object](p.t, want))
}

// send has no error: a client that left is seen in its messages.
func (p peer) send(text string) {
	_ = p.socket.Write(context.Background(), websocket.MessageText, []byte(text))
}

func (p peer) subscribed(id string) {
	p.t.Helper()
	p.want(`{"op":"subscribe","id":"` + id + `","channel":"trades","market":"ETH"}`)
}

func (p peer) close(code int) { _ = p.socket.Close(websocket.StatusCode(code), "") }

// hold waits until the client leaves.
func (p peer) hold() { _, _, _ = p.socket.Read(context.Background()) }

// service gives each connection the next script. A script is a func(peer) or an http.HandlerFunc.
func service(t *testing.T, scripts ...any) http.Handler {
	next := make(chan any, len(scripts))
	for _, script := range scripts {
		next <- script
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compare(t, "the path", r.URL.String(), "/api/v1/stream")
		compare(t, "the key", r.Header.Values("Authorization"), []string{"Bearer " + exampleKey})
		select {
		case script := <-next:
			if refuse, ok := script.(http.HandlerFunc); ok {
				refuse(w, r)
				return
			}
			socket, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = socket.CloseNow() }()
			script.(func(peer))(peer{t, socket})
		default:
			t.Error("a connection too many")
			w.WriteHeader(http.StatusTeapot)
		}
	})
}

func refusal(status int, header, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if header != "" {
			w.Header().Set("Retry-After", header)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

// pipes is a network in memory, so that the clock of a bubble can jump.
type pipes struct {
	calls chan net.Conn
	done  chan struct{}
}

func (p pipes) Accept() (net.Conn, error) {
	select {
	case call := <-p.calls:
		return call, nil
	case <-p.done:
		return nil, net.ErrClosed
	}
}

func (p pipes) Close() error   { return nil }
func (p pipes) Addr() net.Addr { return &net.TCPAddr{} }

// bubble runs a test against scripts with a clock that jumps over the waits.
func bubble(t *testing.T, config flow.Config, test func(*testing.T, *flow.Client), scripts func(*testing.T) []any) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		network := pipes{make(chan net.Conn), make(chan struct{})}
		server := &http.Server{Handler: service(t, scripts(t)...)}
		go func() { _ = server.Serve(network) }()
		transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			ours, theirs := net.Pipe()
			select {
			case network.calls <- theirs:
				return ours, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}}
		config.BaseURL, config.Transport = "http://localhost/api/v1", transport
		test(t, newClient(t, config, nil))
		transport.CloseIdleConnections()
		close(network.done)
		_ = server.Close()
	})
}

type step struct {
	message flow.Message
	err     error
	after   time.Duration
}

// play collects a stream until it ends or gives a message with the sequence last.
func play(messages iter.Seq2[flow.Message, error], last int64) []step {
	var steps []step
	start := time.Now()
	for message, err := range messages {
		steps = append(steps, step{message, err, time.Since(start)})
		if message == nil {
			continue
		}
		if sequence := reflect.ValueOf(message).FieldByName("Sequence"); sequence.IsValid() && sequence.Int() == last {
			break
		}
	}
	return steps
}

// names describes the steps: the type, with its sequence when it has one.
func names(steps []step) string {
	var texts []string
	for _, s := range steps {
		value := any(s.message)
		if s.err != nil {
			value = s.err
		}
		text := strings.TrimPrefix(strings.TrimPrefix(reflect.TypeOf(value).String(), "*"), "flow.")
		if s.message != nil {
			if sequence := reflect.ValueOf(s.message).FieldByName("Sequence"); sequence.IsValid() {
				text += fmt.Sprintf(" %d", sequence.Int())
			}
		}
		texts = append(texts, text)
	}
	return strings.Join(texts, ", ")
}

func trades(kind, epoch string, sequence int) string {
	return fmt.Sprintf(`{"type":%q,"stream":"trades:ETH","epoch":%q,"sequence":%d,"generated_ms":1,"data":{"trades":[]}}`, kind, epoch, sequence)
}

func book(kind, epoch string, sequence int, data string) string {
	return fmt.Sprintf(`{"type":%q,"stream":"book:ETH","epoch":%q,"sequence":%d,"generated_ms":1,"data":{"book":%s}}`, kind, epoch, sequence, data)
}

func streamError(id, code string, retryable bool, retryAfterMS string) string {
	return fmt.Sprintf(`{"type":"error","id":%s,"stream":null,"error":{"code":%q,"message":"m","retryable":%t,"retry_after_ms":%s,"details":{}}}`,
		id, code, retryable, retryAfterMS)
}

type streamExample struct {
	About  string
	Frames []struct {
		From, Text, Action string
		Close              int
		Applied            *int64
	}
}

func TestStreamExamples(t *testing.T) {
	for name, e := range load[streamExample](t, "stream-*.json", 13) {
		t.Run(name, func(t *testing.T) {
			first := parse[struct{ ID, Channel, Market string }](t, e.Frames[0].Text)
			var want []string
			var applied int64
			var end string
			for _, frame := range e.Frames {
				if frame.Applied != nil {
					applied = *frame.Applied
				}
				switch frame.Action {
				case "", "none", "ignore", "resume", "wait_snapshot":
				case "replace":
					want = append(want, fmt.Sprintf("TradesSnapshot %d", applied))
				case "apply":
					want = append(want, fmt.Sprintf("TradesUpdate %d", applied))
				case "mark_gap":
					want = append(want, "StreamGap")
				case "fail_request":
					want, end = append(want, "Refused"), frame.Action
				case "reconnect_and_resume":
					want, end = append(want, "Disconnected", "Resumed"), frame.Action
				case "stop":
					want, end = append(want, "StreamClosedError"), frame.Action
				default:
					t.Fatalf("unknown action %q", frame.Action)
				}
			}
			// One more update shows that the client has applied what the example says and no more.
			last := trades("update", epochOf(t, e), int(applied)+1)
			if end == "" || end == "reconnect_and_resume" {
				want = append(want, fmt.Sprintf("TradesUpdate %d", applied+1))
			}
			scripts := []any{func(p peer) {
				for _, frame := range e.Frames {
					switch {
					case frame.From == "client":
						p.want(strings.Replace(frame.Text, `"id":"`+first.ID+`"`, `"id":"1"`, 1))
					case frame.Close != 0:
						p.close(frame.Close)
					default:
						p.send(strings.Replace(frame.Text, `"id":"`+first.ID+`"`, `"id":"1"`, 1))
					}
				}
				if end == "" {
					p.send(last)
				}
				p.hold()
			}}
			if end == "reconnect_and_resume" {
				scripts = append(scripts, func(p peer) {
					p.want(fmt.Sprintf(`{"op":"resume","id":"1","stream":"trades:ETH","epoch":%q,"after":%d}`, epochOf(t, e), applied))
					p.send(fmt.Sprintf(`{"type":"resumed","id":"1","stream":"trades:ETH","epoch":%q,"after":%d}`, epochOf(t, e), applied))
					p.send(last)
					p.hold()
				})
			}
			server := httptest.NewServer(service(t, scripts...))
			defer server.Close()
			c := newClient(t, flow.Config{BaseURL: server.URL + "/api/v1", MinWait: time.Millisecond, MaxWait: time.Millisecond}, nil)
			steps := play(c.Stream(t.Context(), flow.Subscription{Channel: first.Channel, Market: first.Market}), applied+1)
			compare(t, "the messages", names(steps), strings.Join(want, ", "))
			checkGaps(t, steps, e)
			if refused, ok := steps[len(steps)-1].message.(flow.Refused); ok && (refused.Market != first.Market || refused.Err.Code == "" || refused.Err.Retryable) {
				t.Errorf("the refusal is %+v", refused)
			}
		})
	}
}

// epochOf is the epoch of the last snapshot.
func epochOf(t *testing.T, e streamExample) string {
	epoch := ""
	for _, frame := range e.Frames {
		if frame.Action == "replace" {
			epoch = parse[struct{ Epoch string }](t, frame.Text).Epoch
		}
	}
	return epoch
}

func checkGaps(t *testing.T, steps []step, e streamExample) {
	t.Helper()
	for _, frame := range e.Frames {
		if frame.Action != "mark_gap" {
			continue
		}
		for len(steps) > 0 {
			gap, ok := steps[0].message.(flow.StreamGap)
			steps = steps[1:]
			if !ok {
				continue
			}
			raw := parse[object](t, frame.Text)
			compare(t, "from_ms", plain(reflect.ValueOf(gap.FromMS)), raw["from_ms"])
			compare(t, "to_ms", plain(reflect.ValueOf(gap.ToMS)), raw["to_ms"])
			compare(t, "reason", gap.Reason, raw["reason"])
			compare(t, "the stream", gap.Channel+":"+gap.Market, raw["stream"])
			break
		}
	}
}

func TestEveryFieldOfAStreamIsReadAndRequired(t *testing.T) {
	row := `{"event_ms":1,"received_ms":2,"trade_id":3,"side":"buy","price":"2999.10","size":"0.5"}`
	level := `{"price":"2999.10","size":"0.5","orders":null}`
	for name, text := range map[string]string{
		"trades": strings.Replace(trades("snapshot", "e", 1), "[]", "["+row+"]", 1),
		"book":   book("snapshot", "e", 1, `{"event_ms":1,"received_ms":2,"bids":[`+level+`],"asks":[`+level+`]}`),
	} {
		t.Run(name, func(t *testing.T) {
			var texts []string
			raw := parse[object](t, text)
			broken(raw, raw, func(_ string, whole any) {
				body, _ := json.Marshal(whole)
				texts = append(texts, string(body))
			})
			var scripts []any
			for _, body := range append(texts, text) {
				scripts = append(scripts, func(p peer) {
					p.send(body)
					p.hold()
				})
			}
			server := httptest.NewServer(service(t, scripts...))
			defer server.Close()
			c := newClient(t, flow.Config{BaseURL: server.URL + "/api/v1"}, nil)
			read := func() []step {
				return play(c.Stream(t.Context(), flow.Subscription{Channel: name, Market: "ETH"}), 1)
			}
			for _, body := range texts {
				steps := read()
				if failure, ok := errors.AsType[*flow.ProtocolError](steps[0].err); !ok || failure.Retryable || len(steps) != 1 {
					t.Errorf("%s gives %s", body, names(steps))
				}
			}
			steps := read()
			value := reflect.ValueOf(steps[0].message)
			compare(t, "the market", value.FieldByName("Market").String(), "ETH")
			for key, child := range raw {
				switch key {
				case "type", "stream":
				case "data":
					same(t, key, child.(object)[name], reflect.Indirect(value.Field(4)))
				default:
					same(t, key, child, field(t, value, key))
				}
			}
		})
	}
}

func TestWrongSubscriptionsDoNotConnect(t *testing.T) {
	c, sent := recorded(t, "{}")
	for name, subscriptions := range map[string][]flow.Subscription{
		"none": nil, "twice": {tradesETH, bookETH, tradesETH},
		"channel": {{Channel: "events", Market: "ETH"}}, "market": {{Channel: "book"}},
	} {
		steps := play(c.Stream(t.Context(), subscriptions...), 0)
		if len(steps) != 1 || !isArgument(steps[0].err) {
			t.Errorf("%s gives %s", name, names(steps))
		}
	}
	compare(t, "the requests", len(*sent), 0)
}

func TestARefusedOpening(t *testing.T) {
	long := strings.Replace(flowError("unauthorized", false, "null"), `"m"`, `"`+strings.Repeat("m", 5000)+`"`, 1)
	unavailable := refusal(503, "3", flowError("unavailable", true, "null"))
	for _, test := range []struct {
		name    string
		scripts []any
		code    string
		after   time.Duration
	}{
		{"final", []any{refusal(401, "", long)}, "unauthorized", 0},
		{"redirect", []any{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/api/v1/stream", http.StatusFound)
		})}, "", 0},
		{"four times", []any{unavailable, unavailable, unavailable, unavailable}, "unavailable", 9 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
				steps := play(c.Stream(t.Context(), tradesETH), 0)
				failure, ok := errors.AsType[*flow.APIError](steps[0].err)
				if len(steps) != 1 || !ok || failure.Code != test.code || steps[0].after != test.after {
					t.Fatalf("%s after %v: %v", names(steps), steps[0].after, steps[0].err)
				}
			}, func(*testing.T) []any { return test.scripts })
		})
	}
}

func TestAnOpeningIsTriedAgainAfterALoss(t *testing.T) {
	bubble(t, flow.Config{Attempts: 1}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 0)
		compare(t, "the messages", names(steps), "TradesSnapshot 5"+strings.Repeat(", Disconnected", 7)+", APIError")
		for i, s := range steps[2:7] {
			compare(t, "the wait", s.message.(flow.Disconnected).RetryIn, 2*time.Second)
			compare(t, "the time", s.after-steps[i+1].after, steps[i+1].message.(flow.Disconnected).RetryIn)
		}
	}, func(*testing.T) []any {
		scripts := []any{func(p peer) {
			p.subscribed("1")
			p.send(trades("snapshot", "e", 5))
			p.close(1012)
		}}
		for range 6 {
			scripts = append(scripts, refusal(503, "2", ""))
		}
		return append(scripts, refusal(403, "", flowError("forbidden", false, "null")))
	})
}

func TestTheWaitsGrowUntilAConnectionLasts(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 9)
		compare(t, "the messages", names(steps), strings.Repeat("Disconnected, ", 8)+strings.Repeat("TradesSnapshot 5, Disconnected, ", 4)+"TradesSnapshot 7, Disconnected, TradesSnapshot 9")
		most := 500 * time.Millisecond
		var longest time.Duration // Of the ones after a short connection with data.
		for i, s := range steps[:18] {
			lost, ok := s.message.(flow.Disconnected)
			if !ok {
				if s.message.(flow.TradesSnapshot).Sequence == 7 {
					most = 500 * time.Millisecond
				}
				continue
			}
			if i > 8 && i < 16 {
				longest = max(longest, lost.RetryIn)
			}
			most = min(2*most, 30*time.Second)
			if lost.RetryIn < 500*time.Millisecond || lost.RetryIn > most {
				t.Errorf("wait %d is %v, want at most %v", i, lost.RetryIn, most)
			}
		}
		// They are random: four small ones by chance happen once in millions of runs.
		if longest <= time.Second {
			t.Errorf("the longest wait is %v", longest)
		}
	}, func(*testing.T) []any {
		var scripts []any
		for range 8 {
			scripts = append(scripts, func(p peer) { p.close(1001) })
		}
		for range 4 {
			scripts = append(scripts, func(p peer) {
				p.send(trades("snapshot", "e", 5))
				p.close(4408)
			})
		}
		return append(scripts, func(p peer) {
			p.hold() // For the request, since a pipe has no buffer.
			p.send(trades("snapshot", "e", 7))
			time.Sleep(30 * time.Second)
			p.close(4408)
		}, func(p peer) {
			p.send(trades("snapshot", "f", 9))
			p.hold()
		})
	})
}

func TestASilenceIsALoss(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 6)
		compare(t, "the messages", names(steps), "TradesSnapshot 5, Disconnected, Resumed, TradesUpdate 6")
		compare(t, "the silence", steps[1].after-steps[0].after, 75*time.Second)
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			p.send(trades("snapshot", "e", 5))
			time.Sleep(30 * time.Second)
			p.send(`{"type":"heartbeat","generated_ms":1}`)
			p.hold()
		}, func(p peer) {
			p.want(`{"op":"resume","id":"1","stream":"trades:ETH","epoch":"e","after":5}`)
			p.send(`{"type":"resumed","id":"1","stream":"trades:ETH","epoch":"e","after":5}`)
			p.send(trades("update", "e", 6))
			p.hold()
		}}
	})
}

func TestAPingIsAFrameAndTheTimeOfTheCallerDoesNotCount(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		var got []step
		for message, err := range c.Stream(t.Context(), tradesETH) {
			got = append(got, step{message: message, err: err})
			if len(got) == 3 {
				break
			}
			time.Sleep(10 * time.Minute)
		}
		compare(t, "the messages", names(got), "TradesSnapshot 5, TradesUpdate 6, TradesUpdate 7")
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			p.send(trades("snapshot", "e", 5))
			for range 3 {
				p.send(`{"type":"heartbeat","generated_ms":1}`)
			}
			p.send(trades("update", "e", 6))
			ctx := p.socket.CloseRead(context.Background())
			for range 4 {
				time.Sleep(30 * time.Second)
				_ = p.socket.Ping(ctx)
			}
			p.send(trades("update", "e", 7))
			<-ctx.Done()
		}}
	})
}

func TestTheCloseCodes(t *testing.T) {
	for _, test := range []struct {
		name, before string
		code         int
		wait         time.Duration
	}{
		{"too many with a delay", streamError("null", "rate_limited", true, "7000"), 4429, 7 * time.Second},
		{"too many without one", "", 4429, time.Minute},
		{"bad request", "", 4400, 0},
		{"unauthorized", "", 4401, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
				steps := play(c.Stream(t.Context(), tradesETH), 1)
				last := steps[0].err
				if test.wait > 0 {
					compare(t, "the messages", names(steps), "Disconnected, TradesSnapshot 1")
					compare(t, "the wait", steps[1].after-steps[0].after, test.wait)
					last = steps[0].message.(flow.Disconnected).Err
				}
				closed, ok := errors.AsType[*flow.StreamClosedError](last)
				if !ok || closed.Code != test.code {
					t.Fatalf("the error is %v", last)
				}
			}, func(*testing.T) []any {
				scripts := []any{func(p peer) {
					p.subscribed("1")
					if test.before != "" {
						p.send(test.before)
					}
					p.close(test.code)
				}}
				if test.wait > 0 {
					scripts = append(scripts, func(p peer) {
						p.subscribed("1")
						p.send(trades("snapshot", "e", 1))
						p.hold()
					})
				}
				return scripts
			})
		})
	}
}

// deaf is a connection that can be read but takes no more requests, as one that the service closed.
type deaf struct{ io.ReadWriteCloser }

func (deaf) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestAFailedSendKeepsTheFramesBeforeTheClose(t *testing.T) {
	server := httptest.NewServer(service(t, func(p peer) {
		// The pong of the client fails too.
		soon, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_ = p.socket.Ping(soon)
		p.send(streamError("null", "rate_limited", true, "20"))
		p.close(4429)
	}, func(p peer) {
		p.subscribed("1")
		p.want(`{"op":"subscribe","id":"2","channel":"book","market":"ETH"}`)
		p.send(trades("snapshot", "e", 1))
		p.hold()
	}))
	defer server.Close()
	calls := 0
	c := newClient(t, flow.Config{BaseURL: server.URL + "/api/v1"}, func(request *http.Request) (*http.Response, error) {
		response, err := http.DefaultTransport.RoundTrip(request)
		if calls++; err == nil && calls == 1 {
			response.Body = deaf{response.Body.(io.ReadWriteCloser)}
		}
		return response, err
	})
	steps := play(c.Stream(t.Context(), tradesETH, bookETH), 1)
	compare(t, "the messages", names(steps), "Disconnected, TradesSnapshot 1")
	lost := steps[0].message.(flow.Disconnected)
	closed, ok := errors.AsType[*flow.StreamClosedError](lost.Err)
	if !ok || closed.Code != 4429 || lost.RetryIn != 20*time.Millisecond {
		t.Errorf("the loss is %+v", lost)
	}
}

func TestABookSubscribesAgainAndARefusedOneDoesNot(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		other := flow.Subscription{Channel: flow.ChannelBook, Market: "eth"}
		steps := play(c.Stream(t.Context(), other, bookETH), 9)
		compare(t, "the messages", names(steps), "Refused, BookSnapshot 0, BookUpdate 1, Disconnected, BookSnapshot 9")
		if steps[1].message.(flow.BookSnapshot).Book != nil || steps[2].message.(flow.BookUpdate).Book == nil {
			t.Error("the books are wrong")
		}
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.want(`{"op":"subscribe","id":"1","channel":"book","market":"eth"}`)
			p.want(`{"op":"subscribe","id":"2","channel":"book","market":"ETH"}`)
			p.send(streamError(`"1"`, "unknown_market", false, "null"))
			p.send(book("snapshot", "a", 0, "null"))
			p.send(book("update", "a", 1, `{"event_ms":1,"received_ms":2,"bids":[],"asks":[]}`))
		}, func(p peer) {
			p.want(`{"op":"subscribe","id":"1","channel":"book","market":"ETH"}`)
			p.send(book("snapshot", "b", 9, "null"))
			p.hold()
		}}
	})
}

func TestARetryableSubscriptionIsAskedAgainWhileTheOthersGoOn(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH, bookETH), 9)
		compare(t, "the messages", names(steps), "BookSnapshot 0, BookUpdate 1, TradesSnapshot 9")
		if first, second := steps[1].after, steps[2].after; first != 2*time.Second || second < 5500*time.Millisecond || second > 6*time.Second {
			t.Errorf("the times are %v and %v", first, second)
		}
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			p.want(`{"op":"subscribe","id":"2","channel":"book","market":"ETH"}`)
			p.send(streamError(`"1"`, "unavailable", true, "5000"))
			p.send(book("snapshot", "a", 0, "null"))
			time.Sleep(2 * time.Second)
			p.send(book("update", "a", 1, "null"))
			p.subscribed("3")
			p.send(streamError(`"3"`, "unavailable", true, "500"))
			p.subscribed("4")
			p.send(trades("snapshot", "e", 9))
			p.hold()
		}}
	})
}

func TestALossDoesNotShortenTheWaitOfASubscription(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 9)
		compare(t, "the messages", names(steps), "Disconnected, TradesSnapshot 9")
		compare(t, "the time", steps[1].after, 6*time.Second)
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			p.send(streamError(`"1"`, "unavailable", true, "6000"))
			p.close(1001)
		}, func(p peer) {
			p.subscribed("1")
			p.send(trades("snapshot", "e", 9))
			p.hold()
		}}
	})
}

func TestOneLossAsksOnceAndIsNotShown(t *testing.T) {
	bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 9)
		compare(t, "the messages", names(steps), "TradesSnapshot 5, TradesUpdate 6, TradesUpdate 7, TradesSnapshot 9")
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			p.send(trades("snapshot", "e", 5))
			p.send(trades("update", "another", 6)) // Another epoch is never the next one nor a loss.
			p.send(trades("update", "another", 9))
			p.send(trades("update", "e", 7))
			p.want(`{"op":"resume","id":"2","stream":"trades:ETH","epoch":"e","after":5}`)
			p.send(trades("update", "e", 8))
			p.send(trades("update", "e", 6)) // Before resumed it is ignored too.
			p.send(`{"type":"resumed","id":"2","stream":"trades:ETH","epoch":"e","after":5}`)
			p.send(trades("update", "e", 6))
			p.send(trades("update", "e", 7))
			p.send(trades("update", "e", 9))
			p.want(`{"op":"resume","id":"3","stream":"trades:ETH","epoch":"e","after":7}`)
			p.send(streamError(`"3"`, "resume_expired", false, "null"))
			p.send(trades("update", "e", 8))
			p.send(trades("snapshot", "f", 9))
			p.hold()
		}}
	})
}

func TestAMessageThatIsTooLargeEndsTheStream(t *testing.T) {
	bubble(t, flow.Config{MaxBodyBytes: 200}, func(t *testing.T, c *flow.Client) {
		steps := play(c.Stream(t.Context(), tradesETH), 0)
		compare(t, "the messages", names(steps), "TradesSnapshot 5, ProtocolError")
		if failure := steps[1].err.Error(); !strings.Contains(failure, "exceeds 200 bytes") {
			t.Errorf("the error is %s", failure)
		}
	}, func(*testing.T) []any {
		return []any{func(p peer) {
			p.subscribed("1")
			text := trades("snapshot", "e", 5)
			p.send(text + strings.Repeat(" ", 200-len(text)))
			p.send(text + strings.Repeat(" ", 201-len(text)))
			p.hold()
		}}
	})
}

func TestAStopLeavesAtOnce(t *testing.T) {
	quiet := func(p peer) {
		p.subscribed("1")
		p.hold()
	}
	leave := func(p peer) { p.close(4429) }
	for _, test := range []struct {
		name   string
		script any
		steps  int
	}{
		{"while it reads", quiet, 1},
		{"while it waits", leave, 2},
		{"while it opens", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }), 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(10*time.Second, cancel)
				steps := play(c.Stream(ctx, tradesETH), 0)
				last := steps[len(steps)-1]
				if !errors.Is(last.err, context.Canceled) || last.after != 10*time.Second {
					t.Fatalf("%v after %v", last.err, last.after)
				}
				compare(t, "the messages", len(steps), test.steps)
			}, func(*testing.T) []any { return []any{test.script} })
		})
	}
	t.Run("deadline of the context", func(t *testing.T) {
		bubble(t, flow.Config{}, func(t *testing.T, c *flow.Client) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			steps := play(c.Stream(ctx, tradesETH), 0)
			compare(t, "the messages", names(steps), "DeadlineExceededError")
		}, func(*testing.T) []any { return []any{quiet} })
	})
}

func TestNoErrorOfAStreamShowsTheKey(t *testing.T) {
	bubble(t, flow.Config{Attempts: 1}, func(t *testing.T, c *flow.Client) {
		for range 3 {
			for _, s := range play(c.Stream(t.Context(), tradesETH), 0) {
				for _, value := range []any{s.message, s.err} {
					if text := fmt.Sprintf("%v %+v %#v", value, value, value); strings.Contains(text, exampleKey) {
						t.Errorf("the key is in %s", text)
					}
				}
				if lost, ok := s.message.(flow.Disconnected); ok && strings.Contains(lost.Err.Error(), exampleKey) {
					t.Errorf("the key is in %v", lost.Err)
				}
			}
		}
	}, func(*testing.T) []any {
		return []any{
			refusal(401, "", ""),
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusSwitchingProtocols) }),
			func(peer) {}, func(p peer) { p.close(4401) },
		}
	})
}
