// The last hour of BTC trades, and the parts of it that Flow does not know.
package main

import (
	"context"
	"errors"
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
	from := time.Now().Add(-time.Hour).UnixMilli()
	count := 0
	var coverage flow.Coverage // Each page has the one of the whole window.
	// After a 429 the client waits its retry_after_ms and asks again, four times in all.
	for page, err := range client.TradePages(context.Background(), "BTC", flow.From(from)) {
		if failure, ok := errors.AsType[*flow.APIError](err); ok && failure.RetryAfterMS != nil {
			log.Fatalf("%v: wait %d ms before another try", err, *failure.RetryAfterMS)
		} else if err != nil {
			log.Fatal(err)
		}
		coverage = page.Coverage
		count += len(page.Rows)
		for _, trade := range page.Rows {
			fmt.Println(time.UnixMilli(trade.ReceivedMS).UTC(), trade.Side, trade.Price, trade.Size)
		}
	}
	for _, gap := range coverage.Gaps {
		fmt.Println("MISSING DATA from", time.UnixMilli(gap.FromMS).UTC(), "to", time.UnixMilli(gap.ToMS).UTC(), gap.Reason)
	}
	fmt.Println(count, "trades. Complete:", coverage.Complete)
}
