[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Version](https://img.shields.io/github/v/tag/quantstratum/flow-go?label=version)](https://github.com/quantstratum/flow-go/tags)
[![Flow API](https://img.shields.io/badge/flow%20api-v1%20draft%205-purple)](./CONTRACT)
[![Go](https://img.shields.io/badge/go-1.27.5%2B-00ADD8)](#installation)
[![Stars](https://img.shields.io/github/stars/quantstratum/flow-go.svg)](https://github.com/quantstratum/flow-go/stargazers)
[![Issues](https://img.shields.io/github/issues/quantstratum/flow-go.svg)](https://github.com/quantstratum/flow-go/issues)
[![PRs](https://img.shields.io/github/issues-pr/quantstratum/flow-go.svg)](https://github.com/quantstratum/flow-go/pulls)
[![Flow](https://img.shields.io/badge/live-flow.quantstratum.com-brightgreen)](https://flow.quantstratum.com)

# flow-go

Official Go client library for the data API of [QuantStratum Flow](https://flow.quantstratum.com), the order flow and market microstructure terminal for Hyperliquid.

`flow-go` gives typed, exact and context aware access to what Flow records and computes: **trades**, **order books**, **market contexts**, **candles**, **funding** and **market events** over REST, and **live trades and books** over one WebSocket. Prices, sizes and rates are exact decimals and never a float, and every answer says what is missing.

> **Status: draft.** The data API is built and tested, and it is not open yet: no customer has a key and there is no opening date. The client is ready for that day, and its interface can change until then.

It is read only. There are no orders, wallets, signing or paper trading.

## Service Compatibility

The contract of the service is pinned by its commit in [`CONTRACT`](./CONTRACT). Its 56 examples of REST, of retries and of the stream are in [`testdata/fixtures`](./testdata/fixtures), and the tests run them all.

| `flow-go` | Flow API | Contract | REST | Stream |
|---|---|---|---|---|
| `0.1.x` | `v1` | Draft 5 | 9 operations | `trades` and `book` |

## Key Features

- **The whole data API**: the nine operations of REST, with lists that follow their cursor to the end, and the live stream with its order, its resume and its new connections.
- **Exact numbers**: `Decimal` keeps the digits of the service: `Cmp` compares by value and `==` does not. `Rat` gives an exact `*big.Rat` for a calculation, and `ParseDecimal` reads a text.
- **Honest about missing data**: `coverage` says which parts of a window Flow does not know. A measure without a value is `nil` with its reason in `Unavailable`, never a zero.
- **Careful retries**: up to four attempts within one deadline. The service decides if an error can be tried again and how long to wait.
- **A stream that recovers alone**: the client checks the sequence of each message, asks for what it missed and connects again after a loss. It tells you when the data is old, and whether something was lost.
- **Strict reading**: an answer that breaks the contract is an error, never an empty list. A new field or a new value does not break the client.
- **The key stays private**: it travels only in a header over TLS, the client follows no redirect, and neither its text form nor an error shows it.
- **Plain Go**: `iter.Seq2` for pages and for the stream, `context.Context` for cancellation and `errors.As` for failures.
- **Safe to share**: many goroutines can use one `Client`. The tests run with the race detector.
- **One dependency**: `github.com/coder/websocket`. REST uses `net/http`.

## Architecture

```mermaid
flowchart LR
    App["Your Go service"] --> Client["flow.Client"]
    Client --> Rest["Reads and lists by page\n(retries, deadline, limits)"]
    Client --> Stream["Live stream\n(order, resume, new connections)"]
    Rest -->|"HTTPS GET /api/v1/*"| Flow["flow.quantstratum.com"]
    Stream -->|"WSS /api/v1/stream"| Flow
```

## Modules

| File | What it has |
|---|---|
| `client.go` | `Client`, `Config`, `Key` |
| `lists.go` | The operations, their options and the lists by page |
| `http.go` | Retries, deadline and limits of a body |
| `stream.go` | `Subscription`, `Message` and its types, order, resume and new connections |
| `models.go` | `Page`, `Trade`, `Book`, `Candle` and the other answers |
| `decimal.go` | `Decimal` |
| `errors.go` | `APIError`, `ProtocolError`, `TransportError` and the others |

## Endpoints & API Key

| Protocol | Address | Format | Key |
|---|---|---|---|
| **REST** | `https://flow.quantstratum.com/api/v1` | HTTPS, JSON, gzip | `Authorization: Bearer qsk_…` |
| **Stream** | `wss://flow.quantstratum.com/api/v1/stream` | WSS, one JSON object in each text frame | The same header in the opening |

A key is only for servers: a page in a browser cannot keep it secret. The examples read it from the environment variable `FLOW_API_KEY`. Do not write it in the code. Its permissions are `history:read`, `aggregates:read`, `events:read` and `ws:stream`, which opens the stream.

## Units & Data Model

| Concept | Form | Meaning |
|---|---|---|
| **Price, size, amount, rate** | Exact decimal, at most 38 digits | A rate is a fraction: `0.0000125` is 0.00125% |
| **Time** | Integer of UTC milliseconds | Its name ends in `MS` |
| **Window** | `[from, to)` | The start is in it and the end is not |
| **Market** | Text with its case | `ETH`, `xyz:NVDA`, `spot:HYPE-USDC` |
| **Side** | Text of the venue | It does not say who took liquidity |
| **No value** | `nil` | The service does not know it. A zero was observed |

What the main types have:

| Type | Fields |
|---|---|
| `Trade` | `EventMS`, `ReceivedMS`, `TradeID`, `Side`, `Price`, `Size` |
| `Book` | `EventMS`, `ReceivedMS`, `Bids`, `Asks` |
| `Level` | `Price`, `Size`, `Orders` |
| `Context` | `ReceivedMS`, `Mark`, `Oracle`, `OpenInterest`, `FundingHourly`, `Volume24h`, `Unavailable` |
| `Candle` | `OpenMS`, `CloseMS`, `Open`, `High`, `Low`, `Close`, `Volume`, `VolumeQuote`, `Trades`, `Partial` |
| `Funding` | `EventMS`, `RateHourly`, `Premium` |
| `Event` | `ID`, `Market`, `Kind`, `Rule`, `State`, `StartMS`, `EndMS`, `KnownMS`, `Parameters`, `Metrics` |
| `Market` | `Market`, `Kind`, `Dex`, `Base`, `Quote`, `SizeDecimals`, `Delisted` |
| `Page` | `Meta`, `Market`, `Window`, `Coverage`, `Rows`, `NextCursor`, `Withheld`, `Limits` |
| `Coverage` | `Dataset`, `Complete`, `ThroughMS`, `Gaps`, `NotExamined` |
| `Unexamined` | `Kind`, `FromMS`, `ToMS`, `Reason` |
| `Limits` | `RateLimit`, `RateRemaining`, `RateResetS`, `QuotaLimit`, `QuotaRemaining`, `QuotaResetMS` |

`trade_id` alone is not unique in a market: compare it together with the time of the venue.

## Installation

It needs Go 1.27.5 or later. The package is not in a public registry yet: install it from its tag.

```sh
go get github.com/quantstratum/flow-go@v0.2.1
```

The name of the package is `flow`.

## Operations

| Operation | Endpoint | What it reads | Permission |
|---|---|---|---|
| `Markets(ctx)` | `GET /markets` | Every market of the catalog | `history:read` |
| `Coverage(ctx, market)` | `GET /coverage` | What Flow recorded of a market: trades, book and contexts | `history:read` |
| `Trades(ctx, market)` | `GET /history/trades` | Recorded prints | `history:read` |
| `Books(ctx, market)` | `GET /history/book` | Recorded books of up to 20 levels a side | `history:read` |
| `Contexts(ctx, market)` | `GET /history/contexts` | Mark, oracle, open interest, funding and volume as they were | `history:read` |
| `Candles(ctx, market, interval)` | `GET /history/candles` | Candles of 1m, 5m, 15m, 1h, 4h or 1d | `aggregates:read` |
| `Funding(ctx, market)` | `GET /history/funding` | Settled funding of a perpetual | `history:read` |
| `Events(ctx)` | `GET /events` | Market events, from the newest to the oldest | `events:read` |
| `Event(ctx, id)` | `GET /events/{id}` | One event at any age | `events:read` |

Each list has another method for every page: `TradePages`, `BookPages`, `ContextPages`, `CandlePages`, `FundingPages` and `EventPages`. Options: `From`, `To`, `Limit` and `Cursor`; `InMarket` and `OfKind` for events; `IncludeDelisted` for markets. One that an operation does not have is an error.

### Windows

Without a start or an end the service uses its default, and `Window` in the answer says which one.

| Data | Default | Longest window | How far back | Ordered by |
|---|---|---|---|---|
| Trades | 15 min | 1 h | 24 h | `ReceivedMS` |
| Books | 1 min | 15 min | 24 h | `ReceivedMS` |
| Contexts | 24 h | 24 h | 6 days | `ReceivedMS` |
| Candles | 240 candles | 1,500 candles and 91 days | The recording | `OpenMS` |
| Funding | 7 days | 30 days | 30 days | `EventMS` |
| Events | 24 h | 24 h | 24 h | `KnownMS` |
| Coverage | 24 h | 6 days | 6 days | `ReceivedMS` |

Divide a longer period into windows: the end of one is the start of the next. The service rounds a window of candles out to whole candles.

### Pages and Missing Data

* Only a `NextCursor` of `nil` is the end of a list. A page can have no rows and still have a next one.
* No rows and `Coverage.Complete`: nothing happened. No rows and a gap: Flow does not know.
* Flow does not look for every kind of event in every market. In the events of one market, `Coverage.NotExamined` has the kinds that it did not look for, each with its part of the window and a reason, also when `Complete` is true. An empty list means that it looked for all of them. Without a market it is `nil`, and the answer does not say.
* Rows inside a gap are real, but there can be more. Never fill a gap with zeros or with the last value.
* A cursor lasts one hour, and a list lasts six. After `cursor_expired` the client does not start again alone: ask again from the time of the last row that you kept, and leave out the rows that you have. Events go from the newest to the oldest, so for them move the end of the window.

## Quick Start

Each example takes the key from `FLOW_API_KEY` or gets a client that is already made.

### 1. Recorded Trades

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/quantstratum/flow-go"
)

func main() {
	key, err := flow.NewKey(os.Getenv("FLOW_API_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	client, err := flow.NewClient(key, flow.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	page, err := client.Trades(ctx, "ETH", flow.Limit(100)) // One page of the default window.
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(page.Rows), "rows")

	hourAgo := time.Now().Add(-time.Hour).UnixMilli()
	var coverage flow.Coverage
	for page, err := range client.TradePages(ctx, "ETH", flow.From(hourAgo)) { // Every page.
		if err != nil {
			log.Fatal(err)
		}
		for _, trade := range page.Rows {
			fmt.Println(trade.ReceivedMS, trade.Side, trade.Price, trade.Size)
		}
		coverage = page.Coverage // Each page has the one of the whole window.
	}
	for _, gap := range coverage.Gaps {
		fmt.Println("MISSING DATA", gap.FromMS, gap.ToMS, gap.Reason)
	}
}
```

### 2. Catalog, Coverage, Candles, Funding, Contexts and Events

```go
func readMarket(ctx context.Context, client *flow.Client) error {
	catalog, err := client.Markets(ctx)
	if err != nil {
		return err
	}
	fmt.Println(len(catalog.Markets), "markets")

	report, err := client.Coverage(ctx, "ETH")
	if err != nil {
		return err
	}
	for _, dataset := range report.Datasets {
		fmt.Println(dataset.Dataset, dataset.Complete, dataset.Gaps)
	}

	candles, err := client.Candles(ctx, "ETH", "1h")
	if err != nil {
		return err
	}
	for _, candle := range candles.Rows {
		fmt.Println(candle.OpenMS, candle.Open, candle.Close, candle.Volume, candle.Partial)
	}

	funding, err := client.Funding(ctx, "ETH")
	if err != nil {
		return err
	}
	for _, settlement := range funding.Rows {
		fmt.Println(settlement.EventMS, settlement.RateHourly)
	}

	contexts, err := client.Contexts(ctx, "ETH")
	if err != nil {
		return err
	}
	for _, sample := range contexts.Rows {
		if sample.OpenInterest == nil {
			fmt.Println("no open interest:", sample.Unavailable["open_interest"])
		}
	}

	for page, err := range client.EventPages(ctx, flow.InMarket("ETH")) {
		if err != nil {
			return err
		}
		for _, event := range page.Rows {
			fmt.Println(event.KnownMS, event.Kind, event.Metrics)
		}
	}
	return nil
}
```

### 3. Live Trades and Books

```go
func follow(ctx context.Context, client *flow.Client) error {
	var last []flow.Trade
	for message, err := range client.Stream(ctx,
		flow.Subscription{Channel: flow.ChannelTrades, Market: "ETH"},
		flow.Subscription{Channel: flow.ChannelBook, Market: "ETH"},
	) {
		if err != nil {
			return err
		}
		switch m := message.(type) {
		case flow.TradesSnapshot: // Replaces what you had, and can be empty.
			last = m.Trades
		case flow.TradesUpdate: // New prints.
			last = append(last, m.Trades...)
		case flow.BookSnapshot: // A whole book, or nil when there is no present one.
			fmt.Println("present book:", m.Book != nil, "prints:", len(last))
		case flow.BookUpdate:
			fmt.Println("book changed:", m.Book != nil)
		case flow.StreamGap: // ToMS is nil while it lasts.
			fmt.Println("MISSING DATA from", m.FromMS, "and it still lasts:", m.ToMS == nil)
		case flow.Disconnected:
			fmt.Println("NOT LIVE:", m.Err, "Next try in", m.RetryIn)
		case flow.Resumed:
			fmt.Println(m.Channel, m.Market, "live again, and nothing was lost")
		case flow.Refused:
			fmt.Println(m.Market, "refused:", m.Err)
		}
	}
	return nil // The service refused every subscription.
}
```

### 4. Settings and Errors

```go
func readWithCare(ctx context.Context, key flow.Key) error {
	client, err := flow.NewClient(key, flow.Config{Deadline: 20 * time.Second, Attempts: 2})
	if err != nil {
		return err
	}
	_, err = client.Trades(ctx, "ETH")
	if failure, ok := errors.AsType[*flow.APIError](err); ok {
		fmt.Println(failure.Status, failure.Code, failure.Retryable, failure.RequestID)
		if failure.RetryAfterMS != nil {
			fmt.Println("wait", *failure.RetryAfterMS, "ms")
		}
	} else if errors.Is(err, context.DeadlineExceeded) {
		fmt.Println("no answer in time")
	}
	return err
}
```

Two complete programs are in [`examples`](./examples): one reads the last hour of trades and the other follows a market live.

```sh
export FLOW_API_KEY=...
go run ./examples/history
go run ./examples/live
```

## Live Stream

| Message | What it means |
|---|---|
| `TradesSnapshot` | The last prints. They replace all that you had, and there can be none |
| `TradesUpdate` | New prints. None is left out |
| `BookSnapshot` | The present book, or `nil` when there is none |
| `BookUpdate` | The whole book after a change. It replaces the one that you had. Some in between can be left out |
| `StreamGap` | A time that Flow did not see. While it lasts its `ToMS` is `nil`. Another one with the same `FromMS` has the end |
| `Disconnected` | The connection is lost, and the client tries again after `RetryIn`. What you have can be old |
| `Resumed` | After a loss, this subscription goes on and nothing was lost |
| `Refused` | The service does not take this subscription. The others go on |

* After a loss, each subscription gives `Resumed` or a new snapshot. With a snapshot, prints in between can be missing: read the recorded trades later.
* The first opening has the attempts and the deadline of a read. After it, the client connects again for as long as you read.
* A key that is not valid any more ends the stream with `*APIError` or `*StreamClosedError`. When every subscription is refused, the stream ends.
* The waits grow while the connections are short, since each opening counts in the quota. They start again from the shortest one after a connection that gave data for 30 seconds, the longest wait of the retry setting.
* Without any frame for 45 seconds the connection is lost. The client answers the pings itself.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.
* The list of subscriptions is fixed. For other markets open another stream. The service allows 20 streams in a connection and 3 connections in an account, and these limits can change.
* Leave the loop or cancel the context to stop.

## Errors, Retries & Limits

| Error | When |
|---|---|
| `*APIError` | The service refused the request or failed. It has `Status`, `Code`, `Message`, `Retryable`, `RetryAfterMS`, `Details`, `RequestID`, `Limits` |
| `*ProtocolError` | A correct status with an answer that does not follow the contract |
| `*TransportError` | The request got no complete answer |
| `*DeadlineExceededError` | The total time of the read ran out, retries included |
| `*StreamClosedError` | The service closed the stream for good. 4401 is a key that is not valid any more |
| `*ArgumentError` | A wrong argument |

Find them with `errors.As` or `errors.AsType`. `errors.Is` finds `context.Canceled` and `context.DeadlineExceeded`. A wrong argument is an `*ArgumentError`, and nothing is sent. Inside a stream an `APIError` has the `Status` 0.

| Code | HTTP | Tried again |
|---|---|---|
| `bad_request`, `cursor_invalid` | 400 | No |
| `unauthorized` | 401 | No |
| `forbidden` | 403 | No |
| `unknown_market`, `not_recorded`, `not_found` | 404 | No |
| `withheld` | 409 | No |
| `delisted_market`, `cursor_expired` | 410 | No |
| `window_too_large` | 413 | No |
| `not_ready` | 425 | Yes |
| `rate_limited` | 429 | Yes |
| `quota_exceeded` | 429 | No, until the next UTC day |
| `internal`, `unavailable`, `timeout` | 500, 503, 504 | Yes |

The wait is the one that the service asks for. Without one, it is a random wait that grows. The figures of a key come in `Limits` with each answer: read them there and do not write them in your code.

### Settings

| Setting | Default | What it does |
|---|---|---|
| `BaseURL` | `flow.BaseURL` | Another address, for tests. It must use https, except on this machine |
| `Deadline` | 60 s | Total time of one read, with its retries and waits |
| `Attempts` | 4 | Attempts in total |
| `MinWait`, `MaxWait` | 0.5 s, 30 s | Bounds of the random wait between attempts |
| `MaxBodyBytes` | 32 MiB | Largest body after decompression |
| `Transport` | `http.DefaultTransport` | Another `http.RoundTripper`. It sees the key |

They are the fields of `flow.Config`. A field that is zero takes its default.

## Repository Layout

```text
flow-go/
├── client.go             # Client, Config and Key
├── lists.go              # Operations, options and lists by page
├── http.go               # Retries, deadline and limits
├── stream.go             # Live stream: order, resume and new connections
├── models.go             # Answers of the service
├── decimal.go            # Exact decimal
├── errors.go             # Types of error
├── decode.go             # Strict reading of JSON
├── doc.go                # Package documentation and Version
├── examples/             # history and live
├── testdata/fixtures/    # Fixtures of the contract
├── CONTRACT              # Commit of the contract
├── LICENSE
├── Makefile
└── go.mod
```

## Building & Verification

```sh
make pre-push
```

`make pre-push` runs every check:

1. `fmt-check`: `gofmt -s -l .`
2. `vet`: `go vet ./...` and `go mod tidy -diff`
3. `build`: `go build ./...`
4. `test`: `go test -race ./...`, with every fixture of the contract

It needs only Go and a C compiler for the race detector.

## Other Languages

- [flow-py](https://github.com/quantstratum/flow-py): Python
- [flow-js](https://github.com/quantstratum/flow-js): TypeScript
- [flow-rs](https://github.com/quantstratum/flow-rs): Rust
- [flow-cpp](https://github.com/quantstratum/flow-cpp): C++

## License

MIT; see [LICENSE](./LICENSE). It covers this client. The Flow service is proprietary software of QuantStratum.

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** <https://github.com/quantstratum/flow-go>
- **Service:** <https://flow.quantstratum.com>
- **Web:** <https://quantstratum.com>
