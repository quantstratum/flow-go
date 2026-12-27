package flow_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/quantstratum/flow-go"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func answer(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

func newClient(t *testing.T, config flow.Config, handler transport) *flow.Client {
	t.Helper()
	key, err := flow.NewKey(exampleKey)
	if err != nil {
		t.Fatal(err)
	}
	if handler != nil {
		config.Transport = handler
	}
	c, err := flow.NewClient(key, config)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// recorded gives the same body to every request.
func recorded(t *testing.T, body string) (*flow.Client, *[]*http.Request) {
	t.Helper()
	sent := &[]*http.Request{}
	return newClient(t, flow.Config{}, func(request *http.Request) (*http.Response, error) {
		*sent = append(*sent, request)
		return answer(200, body), nil
	}), sent
}

func emptyPage(t *testing.T) string {
	t.Helper()
	return examples(t, "rest-trades-empty-page-continues.json", 1)["rest-trades-empty-page-continues"].Response.Body
}

func TestTheDefaultAddressIsVersionOneAndTheCaseIsKept(t *testing.T) {
	c, sent := recorded(t, emptyPage(t))
	if _, err := c.Trades(t.Context(), "xyz:NVDA"); err != nil {
		t.Fatal(err)
	}
	compare(t, "the address", (*sent)[0].URL.String(),
		"https://flow.quantstratum.com/api/v1/history/trades?market=xyz%3ANVDA")
}

func TestARepeatedCursorStopsTheIteration(t *testing.T) {
	c, sent := recorded(t, emptyPage(t))
	pages := 0
	var last error
	for page, err := range c.TradePages(t.Context(), "ETH") {
		if last = err; page != nil {
			pages++
		}
	}
	failure, ok := errors.AsType[*flow.ProtocolError](last)
	if !ok || !strings.Contains(failure.Message, "cursor") || pages != 2 || len(*sent) != 2 {
		t.Fatalf("%d pages, %d requests and %v", pages, len(*sent), last)
	}
}

func TestTheFirstCursorCountsAsSeen(t *testing.T) {
	c, sent := recorded(t, emptyPage(t))
	var last error
	for _, err := range c.TradePages(t.Context(), "ETH", flow.Cursor("c2_example")) {
		last = err
	}
	if _, ok := errors.AsType[*flow.ProtocolError](last); !ok || len(*sent) != 1 {
		t.Fatalf("%d requests and %v", len(*sent), last)
	}
}

func TestTheCallerCanStopTheIterationAndStartItAgain(t *testing.T) {
	c, sent := recorded(t, emptyPage(t))
	pages := c.TradePages(t.Context(), "ETH", flow.From(1), flow.To(2))
	for range 2 {
		for range pages {
			break
		}
	}
	compare(t, "the requests", len(*sent), 2)
	for _, request := range *sent {
		compare(t, "the query", request.URL.RawQuery, "from=1&market=ETH&to=2")
	}
}

func TestAnErrorEndsTheIteration(t *testing.T) {
	c, sent := recorded(t, "{}")
	count := 0
	for page, err := range c.TradePages(t.Context(), "ETH") {
		if count++; page != nil || err == nil {
			t.Error("an error comes without a page")
		}
	}
	for _, err := range c.TradePages(t.Context(), "") {
		if _, ok := errors.AsType[*flow.ArgumentError](err); !ok {
			t.Errorf("the error is %v", err)
		}
		count++
	}
	if count != 2 || len(*sent) != 1 {
		t.Fatalf("%d steps and %d requests", count, len(*sent))
	}
}

func TestAWrongFieldIsAnErrorAndIsNotTriedAgain(t *testing.T) {
	c, sent := recorded(t, `{"meta": {}}`)
	page, err := c.Trades(t.Context(), "ETH")
	failure, ok := errors.AsType[*flow.ProtocolError](err)
	if page != nil || !ok || failure.Retryable || !strings.Contains(failure.Message, "request_id") {
		t.Fatalf("the error is %v", err)
	}
	compare(t, "the requests", len(*sent), 1)
}

func TestAnEventIDIsOneSegment(t *testing.T) {
	c, sent := recorded(t, "{}")
	if _, err := c.Event(t.Context(), "a/b?c"); err == nil {
		t.Error("an empty answer is an error")
	}
	for _, id := range []string{"", ".", "..", strings.Repeat("a", 97)} {
		if _, err := c.Event(t.Context(), id); !isArgument(err) {
			t.Errorf("%q: the error is %v", id, err)
		}
	}
	compare(t, "the requests", len(*sent), 1)
	compare(t, "the path", (*sent)[0].URL.EscapedPath(), "/api/v1/events/a%2Fb%3Fc")
}

func isArgument(err error) bool {
	_, ok := errors.AsType[*flow.ArgumentError](err)
	return ok
}

func TestWrongArgumentsDoNotReachTheService(t *testing.T) {
	c, sent := recorded(t, "{}")
	ctx := t.Context()
	for name, options := range map[string][]flow.Option{
		"empty window":     {flow.From(2), flow.To(2)},
		"negative time":    {flow.From(-1)},
		"time too large":   {flow.To(1 << 53)},
		"no rows":          {flow.Limit(0)},
		"empty cursor":     {flow.Cursor("")},
		"long cursor":      {flow.Cursor(strings.Repeat("a", 513))},
		"another market":   {flow.InMarket("BTC")},
		"given twice":      {flow.Limit(1), flow.Limit(2)},
		"option of events": {flow.OfKind("oi-jump")},
	} {
		if _, err := c.Trades(ctx, "ETH", options...); !isArgument(err) {
			t.Errorf("%s: the error is %v", name, err)
		}
	}
	for _, market := range []string{"", strings.Repeat("a", 65), "\xff"} {
		if _, err := c.Trades(ctx, market); !isArgument(err) {
			t.Errorf("market %q: the error is %v", market, err)
		}
	}
	_, interval := c.Candles(ctx, "ETH", "")
	_, kind := c.Events(ctx, flow.OfKind(""))
	_, limit := c.Coverage(ctx, "ETH", flow.Limit(1))
	_, window := c.Markets(ctx, flow.From(1))
	for _, err := range []error{interval, kind, limit, window} {
		if !isArgument(err) {
			t.Errorf("the error is %v", err)
		}
	}
	compare(t, "the requests", len(*sent), 0)
}

func TestTheOptionsOfMarketsAndEvents(t *testing.T) {
	c, sent := recorded(t, "{}")
	_, _ = c.Markets(t.Context())
	_, _ = c.Markets(t.Context(), flow.IncludeDelisted())
	_, _ = c.Events(t.Context(), flow.InMarket("ETH"), flow.OfKind("oi-jump"))
	// Characters and not bytes are counted.
	_, _ = c.Trades(t.Context(), strings.Repeat("\u00e9", 64))
	var queries []string
	for _, request := range *sent {
		queries = append(queries, request.URL.RawQuery)
	}
	compare(t, "the queries", queries, []string{
		"", "delisted=true", "kind=oi-jump&market=ETH", "market=" + strings.Repeat("%C3%A9", 64),
	})
}
