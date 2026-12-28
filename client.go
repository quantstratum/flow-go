package flow

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// BaseURL is the address of the service.
const BaseURL = "https://flow.quantstratum.com/api/v1"

// Config changes a client. A field that is zero takes its default.
type Config struct {
	// BaseURL is the address of the service. It must use https, except on this machine.
	BaseURL string
	// Deadline is the total time of one read, with its retries and waits. 60 s by default.
	Deadline time.Duration
	// Attempts counts the first one too. 4 by default.
	Attempts int
	// MinWait and MaxWait bound the random wait between attempts, when the service asks for none.
	// 0.5 s and 30 s by default.
	MinWait, MaxWait time.Duration
	// MaxBodyBytes is the largest body after decompression. 32 MiB by default.
	MaxBodyBytes int64
	// Transport is http.DefaultTransport by default. It sees the key in the header. For a stream the
	// body of its 101 answer must be an io.ReadWriteCloser, as http.Transport gives it.
	Transport http.RoundTripper
}

// Client reads the data API. It is safe for use by many goroutines.
type Client struct {
	key    Key
	config Config
	http   *http.Client
}

// NewClient makes a client. It sends nothing.
func NewClient(key Key, config Config) (*Client, error) {
	if key.secret == nil {
		return nil, &ArgumentError{"the key is empty: use NewKey"}
	}
	defaultTo(&config.BaseURL, BaseURL)
	defaultTo(&config.Deadline, 60*time.Second)
	defaultTo(&config.Attempts, 4)
	defaultTo(&config.MinWait, 500*time.Millisecond)
	defaultTo(&config.MaxWait, 30*time.Second)
	defaultTo(&config.MaxBodyBytes, 32<<20)
	if config.Deadline < 0 || config.MaxBodyBytes < 0 {
		return nil, &ArgumentError{"the deadline and the size limit must be positive"}
	}
	if config.Attempts < 0 || config.MinWait < 0 || config.MaxWait < 0 {
		return nil, &ArgumentError{"the attempts and their waits must be positive"}
	}
	if err := checkBase(config.BaseURL); err != nil {
		return nil, err
	}
	config.BaseURL = strings.TrimRight(config.BaseURL, "/")
	return &Client{key, config, &http.Client{
		Transport: config.Transport,
		// The key must not reach another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func defaultTo[T comparable](field *T, value T) {
	var zero T
	if *field == zero {
		*field = value
	}
}

// checkBase does not repeat the address in its errors, since it can hold a password.
func checkBase(address string) error {
	base, err := url.Parse(address)
	if err != nil || base.Host == "" {
		return &ArgumentError{"the base address is not valid"}
	}
	loopback := slices.Contains([]string{"localhost", "127.0.0.1", "::1"}, strings.ToLower(base.Hostname()))
	if base.Scheme != "https" && (base.Scheme != "http" || !loopback) {
		return &ArgumentError{"the base address must use https"}
	}
	if base.User != nil || strings.ContainsAny(address, "?#") {
		return &ArgumentError{"the base address must have no user, query or fragment"}
	}
	return nil
}

// String shows no key.
func (c Client) String() string { return "flow.Client(" + c.config.BaseURL + ")" }

// GoString shows no key.
func (c Client) GoString() string { return c.String() }

// Format shows no key with any verb.
func (c Client) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, c.String()) }

// Option is one optional parameter of a read.
type Option struct {
	name, text string
	number     int64
}

// From is the first moment of the window in UTC milliseconds, included.
func From(ms int64) Option { return numberOption("from", ms) }

// To is the end of the window in UTC milliseconds, not included.
func To(ms int64) Option { return numberOption("to", ms) }

// Limit is the most rows of a page.
func Limit(rows int64) Option { return numberOption("limit", rows) }

// Cursor starts at a page: the NextCursor of the one before it, for the same market and method.
// Limit can change.
func Cursor(cursor string) Option { return Option{name: "cursor", text: cursor} }

// InMarket keeps the events of one market.
func InMarket(market string) Option { return Option{name: "market", text: market} }

// OfKind keeps the events of one kind.
func OfKind(kind string) Option { return Option{name: "kind", text: kind} }

// IncludeDelisted adds the markets that the venue removed.
func IncludeDelisted() Option { return Option{name: "delisted", text: "true"} }

func numberOption(name string, number int64) Option {
	return Option{name, strconv.FormatInt(number, 10), number}
}

func checkText(name, value string, longest int) error {
	if n := utf8.RuneCountInString(value); n < 1 || n > longest || !utf8.ValidString(value) {
		return &ArgumentError{fmt.Sprintf("%s must have from 1 to %d characters", name, longest)}
	}
	return nil
}

func (o Option) check() error {
	switch o.name {
	case "from", "to":
		if o.number < 0 || o.number > maxInteger {
			return &ArgumentError{o.name + " must be a time in UTC milliseconds"}
		}
	case "limit":
		if o.number < 1 {
			return &ArgumentError{"limit must be 1 or more"}
		}
	case "market", "kind":
		return checkText(o.name, o.text, 64)
	case "interval":
		return checkText(o.name, o.text, 16)
	case "cursor":
		return checkText(o.name, o.text, 512)
	}
	return nil
}

func query(options []Option, allowed ...string) (url.Values, error) {
	values := url.Values{}
	from, to := int64(-1), int64(math.MaxInt64)
	for _, option := range options {
		if !slices.Contains(allowed, option.name) {
			return nil, &ArgumentError{fmt.Sprintf("this read has no option %q", option.name)}
		}
		if values.Has(option.name) {
			return nil, &ArgumentError{option.name + " is given twice"}
		}
		if err := option.check(); err != nil {
			return nil, err
		}
		values.Set(option.name, option.text)
		switch option.name {
		case "from":
			from = option.number
		case "to":
			to = option.number
		}
	}
	if from >= to {
		return nil, &ArgumentError{"from must be before to"}
	}
	return values, nil
}

func with(options []Option, more ...Option) []Option { return slices.Concat(more, options) }

// Markets reads the catalog. Option: IncludeDelisted.
func (c *Client) Markets(ctx context.Context, options ...Option) (*MarketList, error) {
	values, err := query(options, "delisted")
	if err != nil {
		return nil, err
	}
	f, limits, err := c.get(ctx, "/markets", values)
	if err != nil {
		return nil, err
	}
	list := &MarketList{
		Meta:      readMeta(f.child("meta")),
		CatalogMS: f.integer("catalog_ms"),
		Markets:   rows(f, "markets", readMarket),
		Limits:    limits,
	}
	return checked(list, f)
}

// Coverage reads what Flow recorded of one market. Options: From and To.
func (c *Client) Coverage(ctx context.Context, market string, options ...Option) (*CoverageReport, error) {
	values, err := query(with(options, InMarket(market)), "market", "from", "to")
	if err != nil {
		return nil, err
	}
	f, limits, err := c.get(ctx, "/coverage", values)
	if err != nil {
		return nil, err
	}
	report := &CoverageReport{
		Meta:     readMeta(f.child("meta")),
		Market:   f.text("market"),
		Window:   readWindow(f.child("window")),
		Datasets: rows(f, "datasets", readCoverage),
		Limits:   limits,
	}
	return checked(report, f)
}

// Event reads one event at any age.
func (c *Client) Event(ctx context.Context, id string) (*EventAnswer, error) {
	if err := checkText("the event id", id, 96); err != nil {
		return nil, err
	}
	if id == "." || id == ".." {
		return nil, &ArgumentError{"the event id is not an identifier"}
	}
	f, limits, err := c.get(ctx, "/events/"+url.PathEscape(id), nil)
	if err != nil {
		return nil, err
	}
	answer := &EventAnswer{
		Meta:   readMeta(f.child("meta")),
		Event:  readEvent(f.child("event")),
		Limits: limits,
	}
	return checked(answer, f)
}

// checked gives an answer only when every field of it was correct.
func checked[T any](answer *T, f fields) (*T, error) {
	if *f.err != nil {
		return nil, *f.err
	}
	return answer, nil
}
