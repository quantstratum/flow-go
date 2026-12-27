// Live BTC trades, until Ctrl+C.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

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
	trades := flow.Subscription{Channel: flow.ChannelTrades, Market: "BTC"}
	for message, err := range client.Stream(context.Background(), trades) {
		if err != nil {
			log.Fatal(err)
		}
		switch m := message.(type) {
		case flow.TradesSnapshot:
			fmt.Println("start again from these", len(m.Trades), "trades")
		case flow.TradesUpdate:
			for _, trade := range m.Trades {
				fmt.Println(trade.EventMS, trade.Side, trade.Price, trade.Size)
			}
		case flow.StreamGap: // A second one with the same start has the end.
			fmt.Println("MISSING DATA from", m.FromMS, "and it still lasts:", m.ToMS == nil)
		case flow.Disconnected:
			fmt.Println("NOT LIVE:", m.Err, "Next try in", m.RetryIn)
		case flow.Resumed:
			fmt.Println("live again, and nothing was lost")
		case flow.Refused:
			fmt.Println("refused:", m.Err)
		}
	}
}
