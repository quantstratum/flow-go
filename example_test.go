package flow_test

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/quantstratum/flow-go"
)

func Example() {
	key, err := flow.NewKey(os.Getenv("FLOW_API_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	client, err := flow.NewClient(key, flow.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	page, err := client.Trades(ctx, "ETH", flow.Limit(100)) // One page.
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(page.Rows))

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
}

func ExampleClient_Stream() {
	key, err := flow.NewKey(os.Getenv("FLOW_API_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	client, err := flow.NewClient(key, flow.Config{})
	if err != nil {
		log.Fatal(err)
	}
	var last []flow.Trade
	for message, err := range client.Stream(context.Background(), flow.Subscription{Channel: flow.ChannelTrades, Market: "ETH"}) {
		if err != nil {
			log.Fatal(err)
		}
		switch m := message.(type) {
		case flow.TradesSnapshot: // Replaces what you had, and can be empty.
			last = m.Trades
		case flow.TradesUpdate: // New prints.
			last = append(last, m.Trades...)
		default:
			fmt.Printf("%d trades, %T %+v\n", len(last), m, m)
		}
	}
}
