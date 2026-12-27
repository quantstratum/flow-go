# flow-go

Read only Go client for the QuantStratum Flow data API, version 1. It uses only the standard library.

**Draft.** The service is not open and no key exists yet. This client follows the REST contract of Flow at
the commit in `CONTRACT` and passes its 41 REST examples, copied to `testdata/fixtures`. The stream comes later.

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

There are no orders, wallets, signing or paper trading. Publication and licence are not decided, so there is no tag.

Run `make pre-push` for every check.
