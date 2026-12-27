# flow-go

Read only Go client for the QuantStratum Flow data API, version 1.

**Draft.** The service is not open and no customer has a key yet. This client follows the contract of Flow at the
commit in `CONTRACT` and passes its examples of REST and of the stream, copied to `testdata/fixtures`.

```go
key, err := flow.NewKey(os.Getenv("FLOW_API_KEY"))
if err != nil {
	log.Fatal(err)
}
client, err := flow.NewClient(key, flow.Config{})
if err != nil {
	log.Fatal(err)
}

page, err := client.Trades(ctx, "ETH", flow.Limit(100)) // One page.

for page, err := range client.TradePages(ctx, "ETH") { // Every page.
	if err != nil {
		log.Fatal(err)
	}
	for _, trade := range page.Rows {
		fmt.Println(trade.ReceivedMS, trade.Price, trade.Size)
	}
	if !page.Coverage.Complete {
		fmt.Println("not known:", page.Coverage.Gaps)
	}
}
```

* Operations: `Markets`, `Coverage`, `Trades`, `Books`, `Contexts`, `Candles`, `Funding`, `Events`, `Event`. Each list has
  another one for every page, such as `TradePages`.
* Options: `From`, `To`, `Limit`, `Cursor`, and `InMarket` and `OfKind` for events. One that an operation does not have is an error.
* Prices, sizes and rates are `Decimal`, never a float. `Rat` gives the exact value for a calculation.
* Times are UTC milliseconds, as `time.Time.UnixMilli` gives them, and windows are `[from, to)`.
* No rows and `Coverage.Complete` is a quiet market. No rows and a gap means that Flow does not know.
* A measure that is nil has its reason in `Unavailable`. A zero was observed.
* After `cursor_expired` the client does not start again alone: see "Pages" in the README of the contract.
* `APIError` has `Code`, `Retryable`, `RetryAfterMS` and `Details`. `ProtocolError` is an answer that breaks the contract.
  `TransportError` is a request without a complete answer. Find them with `errors.As`.
* Reads that can be tried again are tried up to four times within `Config.Deadline`. Cancel the context to stop a read:
  `errors.Is` finds `context.Canceled` and `context.DeadlineExceeded`.
* The key is only for servers. It travels in a header, and the client does not follow redirects.

## Stream

```go
for message, err := range client.Stream(ctx,
	flow.Subscription{Channel: flow.ChannelTrades, Market: "ETH"},
	flow.Subscription{Channel: flow.ChannelBook, Market: "ETH"},
) {
	if err != nil {
		log.Fatal(err)
	}
	switch m := message.(type) {
	case flow.TradesSnapshot: // Replaces what you had, and can be empty.
		last = m.Trades
	case flow.TradesUpdate: // New prints.
		last = append(last, m.Trades...)
	case flow.BookSnapshot:
		book = m.Book // A whole book, or nil when there is none.
	case flow.BookUpdate:
		book = m.Book
	case flow.Disconnected:
		fmt.Println("old data for now, next try in", m.RetryIn)
	default: // StreamGap, Resumed and Refused.
		fmt.Printf("%T %+v\n", m, m)
	}
}
```

* The client keeps the order, asks for what it missed and connects again alone. After a `Disconnected`, each subscription gives
  `Resumed` (nothing was lost) or a new snapshot (prints in between can be missing: ask `Trades` later).
* `StreamGap` is a time that Flow did not see. While it lasts its `ToMS` is nil. Another one with the same `FromMS` ends it.
* `Refused` ends one subscription and the others go on. A key that is not valid ends all with `APIError` or `StreamClosedError`.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.
* Leave the loop or cancel the context to stop. The WebSocket is `github.com/coder/websocket`, the only dependency.

There are no orders, wallets, signing or paper trading. Publication and licence are not decided, so there is no tag.

Run `make pre-push` for every check.
