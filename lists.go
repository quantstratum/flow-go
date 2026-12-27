package flow

import (
	"context"
	"iter"
	"maps"
	"net/url"
)

// list is an operation with pages.
type list[T any] struct {
	path, name string
	read       func(fields) T
	own        []string
}

var (
	trades   = list[Trade]{"/history/trades", "trades", readTrade, []string{"market"}}
	books    = list[Book]{"/history/book", "books", readBook, []string{"market"}}
	contexts = list[Context]{"/history/contexts", "contexts", readContext, []string{"market"}}
	candles  = list[Candle]{"/history/candles", "candles", readCandle, []string{"market", "interval"}}
	funding  = list[Funding]{"/history/funding", "funding", readFunding, []string{"market"}}
	events   = list[Event]{"/events", "events", readEvent, []string{"market", "kind"}}
)

func (l list[T]) query(options []Option) (url.Values, error) {
	return query(options, append([]string{"from", "to", "limit", "cursor"}, l.own...)...)
}

func (l list[T]) page(ctx context.Context, c *Client, options []Option) (*Page[T], error) {
	values, err := l.query(options)
	if err != nil {
		return nil, err
	}
	return l.get(ctx, c, values)
}

func (l list[T]) pages(ctx context.Context, c *Client, options []Option) iter.Seq2[*Page[T], error] {
	return func(yield func(*Page[T], error) bool) {
		values, err := l.query(options)
		if err != nil {
			yield(nil, err)
			return
		}
		seen := map[string]bool{values.Get("cursor"): values.Has("cursor")}
		for {
			page, err := l.get(ctx, c, values)
			if !yield(page, err) || err != nil || page.NextCursor == nil {
				return
			}
			next := *page.NextCursor
			if seen[next] {
				yield(nil, &ProtocolError{Message: "the service repeated a cursor"})
				return
			}
			seen[next] = true
			values = maps.Clone(values)
			values.Set("cursor", next)
		}
	}
}

func (l list[T]) get(ctx context.Context, c *Client, values url.Values) (*Page[T], error) {
	f, limits, err := c.get(ctx, l.path, values)
	if err != nil {
		return nil, err
	}
	page := &Page[T]{
		Meta:       readMeta(f.child("meta")),
		Window:     readWindow(f.child("window")),
		Coverage:   readCoverage(f.child("coverage")),
		Rows:       rows(f, l.name, l.read),
		NextCursor: orNull(f.child("page"), "next", fields.text),
		Limits:     limits,
	}
	if l.name == "events" {
		page.Withheld = new(f.integer("withheld"))
	} else {
		page.Market = f.text("market")
	}
	return checked(page, f)
}

// The options of a list are From, To, Limit and Cursor. A function that ends in Pages reads every
// page from there to the end, and stops at the first error. After cursor_expired it does not start
// again: the README of the contract says how.

// Trades reads a page of recorded prints, from the oldest to the newest by ReceivedMS.
func (c *Client) Trades(ctx context.Context, market string, options ...Option) (*Page[Trade], error) {
	return trades.page(ctx, c, with(options, InMarket(market)))
}

// TradePages reads every page of Trades.
func (c *Client) TradePages(ctx context.Context, market string, options ...Option) iter.Seq2[*Page[Trade], error] {
	return trades.pages(ctx, c, with(options, InMarket(market)))
}

// Books reads a page of recorded books of up to 20 levels a side, by ReceivedMS.
func (c *Client) Books(ctx context.Context, market string, options ...Option) (*Page[Book], error) {
	return books.page(ctx, c, with(options, InMarket(market)))
}

// BookPages reads every page of Books.
func (c *Client) BookPages(ctx context.Context, market string, options ...Option) iter.Seq2[*Page[Book], error] {
	return books.pages(ctx, c, with(options, InMarket(market)))
}

// Contexts reads a page of mark, oracle, open interest and funding as they were, by ReceivedMS.
func (c *Client) Contexts(ctx context.Context, market string, options ...Option) (*Page[Context], error) {
	return contexts.page(ctx, c, with(options, InMarket(market)))
}

// ContextPages reads every page of Contexts.
func (c *Client) ContextPages(ctx context.Context, market string, options ...Option) iter.Seq2[*Page[Context], error] {
	return contexts.pages(ctx, c, with(options, InMarket(market)))
}

// Candles reads a page of candles of 1m, 5m, 15m, 1h, 4h or 1d, by OpenMS. The service rounds both
// ends out to whole candles, and the page says the result.
func (c *Client) Candles(ctx context.Context, market, interval string, options ...Option) (*Page[Candle], error) {
	return candles.page(ctx, c, with(options, InMarket(market), ofInterval(interval)))
}

// CandlePages reads every page of Candles.
func (c *Client) CandlePages(ctx context.Context, market, interval string, options ...Option) iter.Seq2[*Page[Candle], error] {
	return candles.pages(ctx, c, with(options, InMarket(market), ofInterval(interval)))
}

func ofInterval(interval string) Option { return Option{name: "interval", text: interval} }

// Funding reads a page of the settled funding of a perpetual, by EventMS.
func (c *Client) Funding(ctx context.Context, market string, options ...Option) (*Page[Funding], error) {
	return funding.page(ctx, c, with(options, InMarket(market)))
}

// FundingPages reads every page of Funding.
func (c *Client) FundingPages(ctx context.Context, market string, options ...Option) iter.Seq2[*Page[Funding], error] {
	return funding.pages(ctx, c, with(options, InMarket(market)))
}

// Events reads a page of market events, from the newest to the oldest by KnownMS. It has two more
// options: InMarket and OfKind.
func (c *Client) Events(ctx context.Context, options ...Option) (*Page[Event], error) {
	return events.page(ctx, c, options)
}

// EventPages reads every page of Events.
func (c *Client) EventPages(ctx context.Context, options ...Option) iter.Seq2[*Page[Event], error] {
	return events.pages(ctx, c, options)
}
