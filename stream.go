package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// The channels of a stream.
const (
	ChannelTrades = "trades"
	ChannelBook   = "book"
)

// The close codes that change what the client does.
const (
	closeBadRequest   = 4400
	closeUnauthorized = 4401
	closeTooMany      = 4429
)

// silence is the longest time without a frame. The service sends one every 15 seconds.
const silence = 45 * time.Second

// Subscription is one channel of one market.
type Subscription struct {
	Channel string
	Market  string
}

// Message is one of TradesSnapshot, TradesUpdate, BookSnapshot, BookUpdate, StreamGap,
// Disconnected, Resumed and Refused.
type Message interface{ message() }

// TradesSnapshot replaces all the trades that the caller had of the market. It can be empty.
type TradesSnapshot struct {
	Market      string
	Epoch       string
	Sequence    int64
	GeneratedMS int64
	Trades      []Trade
}

// TradesUpdate has the new trades.
type TradesUpdate struct {
	Market      string
	Epoch       string
	Sequence    int64
	GeneratedMS int64
	Trades      []Trade
}

// BookSnapshot is a whole book. Book is nil when there is no present one.
type BookSnapshot struct {
	Market      string
	Epoch       string
	Sequence    int64
	GeneratedMS int64
	Book        *Book
}

// BookUpdate is a whole book too, and takes the place of the one before it.
type BookUpdate struct {
	Market      string
	Epoch       string
	Sequence    int64
	GeneratedMS int64
	Book        *Book
}

// StreamGap is a time that Flow does not know. The book before it is not the present one.
type StreamGap struct {
	Channel string
	Market  string
	FromMS  int64
	// ToMS is nil while it lasts. Another one with the same FromMS has its end.
	ToMS   *int64
	Reason string
}

// Disconnected says that the connection is lost, or that a new one failed. The client tries again
// after RetryIn. The data can be old until each subscription gives Resumed or a snapshot.
type Disconnected struct {
	Err     error
	RetryIn time.Duration
}

// Resumed says that a subscription goes on after a Disconnected without a loss.
type Resumed struct {
	Channel string
	Market  string
}

// Refused says that the service does not take a subscription. The others go on.
type Refused struct {
	Channel string
	Market  string
	Err     *APIError
}

func (TradesSnapshot) message() {}
func (TradesUpdate) message()   {}
func (BookSnapshot) message()   {}
func (BookUpdate) message()     {}
func (StreamGap) message()      {}
func (Disconnected) message()   {}
func (Resumed) message()        {}
func (Refused) message()        {}

// Stream follows live trades and books with one connection. Leave the loop or cancel the context
// to stop it.
//
// The first opening has the attempts and the deadline of a read. After it, the client connects again
// for as long as it takes, and says each failure with a Disconnected. An error comes without a
// message and ends the sequence. It ends without one when every subscription is refused.
//
// A caller that is too slow is disconnected by the service, and then the stream resumes.
func (c *Client) Stream(ctx context.Context, subscriptions ...Subscription) iter.Seq2[Message, error] {
	return func(yield func(Message, error) bool) {
		follower, err := c.newFollower(subscriptions)
		if err == nil {
			follower.yield = yield
			err = follower.run(ctx)
		}
		if err != errDone {
			yield(nil, err)
		}
	}
}

// errDone ends a stream without an error: the caller left or nothing is left to follow.
var errDone = errors.New("done")

type phase int

const (
	waiting phase = iota // For a snapshot.
	live
	resuming
	refused
)

// followed is the state of one subscription.
type followed struct {
	Subscription
	phase   phase
	epoch   string
	applied int64
	// lost says that a Resumed must be shown.
	lost bool
	// id is the request without an answer yet.
	id string
	// again is when to subscribe again, after this number of tries.
	again time.Time
	tries int
}

func (s *followed) name() string { return s.Channel + ":" + s.Market }

// takes says if a message with a sequence is the next one, and counts it. A later one is a loss.
func (s *followed) takes(epoch string, sequence int64) (next, loss bool) {
	if s.phase != live || epoch != s.epoch || sequence <= s.applied {
		return false, false
	}
	if sequence > s.applied+1 {
		return false, true
	}
	s.applied = sequence
	return true, false
}

type follower struct {
	client  *Client
	yield   func(Message, error) bool
	streams []*followed
	// failures counts the connections in a row that were lost before they lasted.
	failures int
	// goodSince is when this connection gave its first snapshot or resumed.
	goodSince time.Time

	// These are of one connection.
	connection   *connection
	requests     int
	retryAfterMS *int64
}

func (c *Client) newFollower(subscriptions []Subscription) (*follower, error) {
	if len(subscriptions) == 0 {
		return nil, &ArgumentError{"a stream needs a subscription"}
	}
	f := &follower{client: c}
	seen := map[Subscription]bool{}
	for _, subscription := range subscriptions {
		if subscription.Channel != ChannelTrades && subscription.Channel != ChannelBook {
			return nil, &ArgumentError{"the channel must be trades or book"}
		}
		if err := checkText("market", subscription.Market, 64); err != nil {
			return nil, err
		}
		if seen[subscription] {
			return nil, &ArgumentError{"a subscription is given twice"}
		}
		seen[subscription] = true
		f.streams = append(f.streams, &followed{Subscription: subscription})
	}
	return f, nil
}

func (f *follower) emit(message Message) error {
	if !f.yield(message, nil) {
		return errDone
	}
	return nil
}

func (f *follower) run(ctx context.Context) error {
	err := f.client.retry(ctx, f.open)
	if err != nil {
		return err
	}
	for {
		if err == nil {
			err = f.follow(ctx)
		}
		if err == errDone {
			return err
		}
		if err := stopped(ctx); err != nil {
			return err
		}
		// Each opening costs a request of the quota, so a short connection does not end the growth.
		if !f.goodSince.IsZero() && time.Since(f.goodSince) >= f.client.config.MaxWait {
			f.failures = 0
		}
		f.goodSince = time.Time{}
		f.failures++
		wait, again := f.client.plan(err, f.failures)
		if !again {
			return err
		}
		if err := f.emit(Disconnected{err, wait}); err != nil {
			return err
		}
		sleep(ctx, wait)
		if err := stopped(ctx); err != nil {
			return err
		}
		opening, cancel := context.WithTimeout(ctx, f.client.config.Deadline)
		err = f.open(opening)
		cancel()
	}
}

func (f *follower) good() {
	if f.goodSince.IsZero() {
		f.goodSince = time.Now()
	}
}

func (f *follower) open(ctx context.Context) (err error) {
	f.requests, f.retryAfterMS = 0, nil
	f.connection, err = f.client.dial(ctx)
	return err
}

type frame struct {
	value any
	err   error
}

// follow uses one connection until it is lost.
func (f *follower) follow(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	// No close frame is sent: the library would wait for its answer, and a stop must not wait.
	defer f.connection.close()
	defer cancel()
	// Without a buffer the reading waits for the caller, one frame ahead of it.
	frames := make(chan frame)
	go f.connection.read(ctx, frames)
	for _, s := range f.streams {
		if s.phase == refused {
			continue
		}
		// The wait that the service asked for a subscription goes on in the new connection.
		if time.Now().Before(s.again) {
			continue
		}
		s.again = time.Time{}
		if s.lost = s.Channel == ChannelTrades && s.phase != waiting; s.lost {
			f.resume(ctx, s)
		} else {
			f.subscribe(ctx, s)
		}
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
		case <-f.due():
			for _, s := range f.streams {
				if !s.again.IsZero() && !time.Now().Before(s.again) {
					f.subscribe(ctx, s)
				}
			}
		case got := <-frames:
			err := got.err
			if closed, ok := err.(*StreamClosedError); ok {
				closed.retryAfterMS = f.retryAfterMS
			}
			if err == nil {
				err = f.handle(ctx, got.value)
			}
			if err != nil {
				return err
			}
		}
	}
}

// due fires when a subscription must be asked again. It is nil when there is none.
func (f *follower) due() <-chan time.Time {
	var first time.Time
	for _, s := range f.streams {
		if !s.again.IsZero() && (first.IsZero() || s.again.Before(first)) {
			first = s.again
		}
	}
	if first.IsZero() {
		return nil
	}
	return time.After(time.Until(first))
}

func (f *follower) subscribe(ctx context.Context, s *followed) {
	s.phase, s.again = waiting, time.Time{}
	f.ask(ctx, s, map[string]any{"op": "subscribe", "channel": s.Channel, "market": s.Market})
}

func (f *follower) resume(ctx context.Context, s *followed) {
	s.phase = resuming
	f.ask(ctx, s, map[string]any{"op": "resume", "stream": s.name(), "epoch": s.epoch, "after": s.applied})
}

func (f *follower) ask(ctx context.Context, s *followed, request map[string]any) {
	f.requests++
	s.id = strconv.Itoa(f.requests)
	request["id"] = s.id
	f.connection.write(ctx, request)
}

func (f *follower) handle(ctx context.Context, value any) error {
	var failure error
	m := readFields(value, "message", &failure)
	kind := m.text("type")
	switch {
	case failure != nil:
	case kind == "snapshot" || kind == "update" || kind == "gap":
		return f.data(ctx, kind, m)
	case kind == "resumed":
		return f.resumed(m)
	case kind == "error":
		return f.refused(m)
	case kind == "subscribed":
		m.text("id")
		m.text("stream")
		m.text("epoch")
	case kind == "heartbeat":
		m.integer("generated_ms")
	}
	return failure
}

func (f *follower) find(is func(*followed) bool) *followed {
	for _, s := range f.streams {
		if s.phase != refused && is(s) {
			return s
		}
	}
	return nil
}

func (f *follower) data(ctx context.Context, kind string, m fields) error {
	name, epoch, sequence := m.text("stream"), m.text("epoch"), m.integer("sequence")
	s := f.find(func(s *followed) bool { return s.name() == name })
	if *m.err != nil || s == nil {
		return *m.err
	}
	message := readMessage(kind, s.Subscription, m)
	if *m.err != nil {
		return *m.err
	}
	if kind == "snapshot" {
		*s = followed{Subscription: s.Subscription, phase: live, epoch: epoch, applied: sequence}
		f.good()
		return f.emit(message)
	}
	next, loss := s.takes(epoch, sequence)
	if loss {
		f.resume(ctx, s)
	}
	if !next {
		return nil
	}
	return f.emit(message)
}

func readMessage(kind string, s Subscription, m fields) Message {
	if kind == "gap" {
		return StreamGap{s.Channel, s.Market, m.integer("from_ms"), orNull(m, "to_ms", fields.integer), m.text("reason")}
	}
	epoch, sequence, generated, data := m.text("epoch"), m.integer("sequence"), m.integer("generated_ms"), m.child("data")
	if s.Channel == ChannelTrades {
		snapshot := TradesSnapshot{s.Market, epoch, sequence, generated, rows(data, "trades", readTrade)}
		if kind == "update" {
			return TradesUpdate(snapshot)
		}
		return snapshot
	}
	book := orNull(data, "book", func(f fields, name string) Book { return readBook(f.child(name)) })
	snapshot := BookSnapshot{s.Market, epoch, sequence, generated, book}
	if kind == "update" {
		return BookUpdate(snapshot)
	}
	return snapshot
}

func (f *follower) resumed(m fields) error {
	id := m.text("id")
	m.text("stream")
	m.text("epoch")
	m.integer("after")
	s := f.find(func(s *followed) bool { return s.phase == resuming && s.id == id })
	if *m.err != nil || s == nil {
		return *m.err
	}
	shown := s.lost
	s.phase, s.id, s.lost, s.tries = live, "", false, 0
	f.good()
	if !shown {
		return nil
	}
	return f.emit(Resumed{s.Channel, s.Market})
}

func (f *follower) refused(m fields) error {
	id := orNull(m, "id", fields.text)
	orNull(m, "stream", fields.text)
	failure := readError(m.child("error"))
	if *m.err != nil {
		return *m.err
	}
	f.retryAfterMS = failure.RetryAfterMS
	s := f.find(func(s *followed) bool { return id != nil && s.id != "" && s.id == *id })
	if s == nil {
		return nil
	}
	s.id = ""
	if failure.Code == "resume_expired" {
		s.phase = waiting
		return nil
	}
	if failure.Retryable {
		s.phase = waiting
		s.tries++
		s.again = time.Now().Add(f.client.waitOr(failure.RetryAfterMS, s.tries))
		return nil
	}
	s.phase = refused
	if err := f.emit(Refused{s.Channel, s.Market, failure}); err != nil {
		return err
	}
	if f.find(func(*followed) bool { return true }) == nil {
		return errDone
	}
	return nil
}

// connection is one WebSocket that notices a silence.
type connection struct {
	socket *websocket.Conn
	limit  int64
	timer  *time.Timer
	silent atomic.Bool
}

// opening gives the error of an answer that does not open the stream. The library keeps only the
// first bytes of its body.
type opening struct{ client *Client }

func (o opening) RoundTrip(request *http.Request) (*http.Response, error) {
	transport := o.client.config.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	response, err := transport.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode == http.StatusSwitchingProtocols {
		if both, ok := response.Body.(io.ReadWriteCloser); ok {
			response.Body = readToTheEnd{both}
		}
		return response, nil
	}
	defer func() { _ = response.Body.Close() }()
	return nil, o.client.refusal(response)
}

// readToTheEnd hides a failed write. The library would stop reading when it cannot send a pong, and
// lose what the service said before it closed. The reading finds the end.
type readToTheEnd struct{ io.ReadWriteCloser }

func (r readToTheEnd) Write(data []byte) (int, error) {
	_, _ = r.ReadWriteCloser.Write(data)
	return len(data), nil
}

func (c *Client) dial(ctx context.Context) (*connection, error) {
	n := &connection{limit: c.config.MaxBodyBytes}
	n.timer = time.AfterFunc(silence, func() {
		n.silent.Store(true)
		n.close()
	})
	n.timer.Stop()
	socket, _, err := websocket.Dial(ctx, c.config.BaseURL+"/stream", &websocket.DialOptions{
		HTTPClient: &http.Client{Transport: opening{c}, CheckRedirect: c.http.CheckRedirect},
		HTTPHeader: c.header(),
		OnPingReceived: func(context.Context, []byte) bool {
			n.timer.Reset(silence)
			return true
		},
	})
	if err != nil {
		if refusal, ok := errors.AsType[*APIError](err); ok {
			return nil, refusal
		}
		if broken, ok := errors.AsType[*ProtocolError](err); ok {
			return nil, broken
		}
		return nil, transportError(err)
	}
	socket.SetReadLimit(n.limit)
	n.socket = socket
	return n, nil
}

func (n *connection) close() { _ = n.socket.CloseNow() }

// write leaves its error to the reading, which knows why the connection was closed.
func (n *connection) write(ctx context.Context, request map[string]any) {
	ctx, cancel := context.WithTimeout(ctx, silence)
	defer cancel()
	text, err := json.Marshal(request)
	if err == nil {
		_ = n.socket.Write(ctx, websocket.MessageText, text)
	}
}

func (n *connection) read(ctx context.Context, frames chan<- frame) {
	for {
		n.timer.Reset(silence)
		_, text, err := n.socket.Read(ctx)
		n.timer.Stop()
		var got frame
		if err != nil {
			got.err = n.failure(err)
		} else {
			got.value, got.err = decodeJSON(text)
		}
		select {
		case frames <- got:
		case <-ctx.Done():
			return
		}
		if got.err != nil {
			return
		}
	}
}

func (n *connection) failure(err error) error {
	if closed, ok := errors.AsType[websocket.CloseError](err); ok {
		return &StreamClosedError{Code: int(closed.Code), Reason: closed.Reason}
	}
	if errors.Is(err, websocket.ErrMessageTooBig) {
		return &ProtocolError{Message: fmt.Sprintf("the message exceeds %d bytes", n.limit)}
	}
	if n.silent.Load() {
		err = fmt.Errorf("no frame in %v", silence)
	}
	return &TransportError{err}
}
