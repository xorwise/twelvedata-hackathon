package stream

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type aliasTick struct {
	symbol string
	price  float64
}

func TestForexCategoryIsNotAnExchange(test *testing.T) {
	ticks := make(chan aliasTick, 8)
	client, connections := runMock(test, []string{"EUR/USD", "GBP/USD"}, time.Minute, func(symbol string, _ time.Time, price float64) error {
		ticks <- aliasTick{symbol, price}
		return nil
	})
	conn := receive(test, connections)
	expectCommand(test, conn, "subscribe", "EUR/USD,GBP/USD")
	send(test, conn, `{"event":"subscribe-status","status":"ok","success":[{"symbol":"EUR/USD","exchange":"PHYSICAL CURRENCY","type":"PHYSICAL_CURRENCY"},{"symbol":"GBP/USD","exchange":"Physical Currency"}]}`)
	send(test, conn, `{"event":"price","symbol":"EUR/USD","exchange":"UNKNOWN","timestamp":1700000000,"price":2}`)
	send(test, conn, `{"event":"price","symbol":"EUR/USD","type":"Physical Currency","timestamp":1700000000,"price":1.09}`)
	send(test, conn, `{"event":"price","symbol":"GBP/USD","exchange":"","timestamp":1700000000,"price":1.2}`)
	send(test, conn, `{"event":"price","symbol":"EUR/USD","exchange":"PHYSICAL CURRENCY","timestamp":1700000000,"price":1.1}`)
	for _, want := range []aliasTick{{"EUR/USD", 1.09}, {"GBP/USD", 1.2}, {"EUR/USD", 1.1}} {
		if got := receive(test, ticks); got != want {
			test.Fatalf("got %+v, want %+v", got, want)
		}
	}
	expectStats(test, client, 2, 0, 3, 0)
	client.SetSymbols([]string{"GBP/USD"})
	expectCommand(test, conn, "unsubscribe", "EUR/USD")
	send(test, conn, `{"event":"unsubscribe-status","success":[{"symbol":"EUR/USD","exchange":"PHYSICAL CURRENCY"}]}`)
	expectStats(test, client, 1, 0, 3, 0)
}

func TestSharedMarketAliases(test *testing.T) {
	for _, remaining := range []string{"RY", "RY:TSX"} {
		test.Run(remaining, func(test *testing.T) {
			ticks := make(chan aliasTick, 16)
			retry := true
			client, connections := runMock(test, []string{"RY", "RY:TSX"}, time.Minute, func(symbol string, timestamp time.Time, price float64) error {
				if timestamp != time.UnixMilli(1700000000123).UTC() {
					test.Errorf("unexpected source timestamp: %v", timestamp)
				}
				if symbol == "RY:TSX" && retry {
					retry = false
					return errors.New("retry only this book")
				}
				ticks <- aliasTick{symbol, price}
				return nil
			})
			conn := receive(test, connections)
			expectCommand(test, conn, "subscribe", "RY,RY:TSX")
			send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000123,"price":1}`)
			send(test, conn, `{"event":"subscribe-status","success":[{"symbol":"RY","exchange":"TSX"},{"symbol":"ry","exchange":"tsx"}]}`)
			send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000123,"price":2}`)
			send(test, conn, `{"event":"price","symbol":"ry:tsx","timestamp":1700000000123,"price":2}`)
			for _, symbol := range []string{"RY", "RY:TSX", "RY", "RY:TSX"} {
				if got := receive(test, ticks); got != (aliasTick{symbol, 2}) {
					test.Fatalf("expected repeated price for %s, got %+v", symbol, got)
				}
			}
			expectStats(test, client, 2, 0, 4, 0)
			if client.Stats().EmitErrors != 1 {
				test.Fatal("expected one downstream retry")
			}
			client.SetSymbols([]string{remaining})
			expectStats(test, client, 1, 0, 4, 0)
			send(test, conn, `{"event":"price","symbol":"RY","exchange":"NYSE","timestamp":1700000000123,"price":3}`)
			send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000123,"price":4}`)
			if got := receive(test, ticks); got != (aliasTick{remaining, 4}) {
				test.Fatalf("wrong surviving alias: %+v", got)
			}
			client.SetSymbols(nil)
			expectCommand(test, conn, "unsubscribe", remaining)
			send(test, conn, `{"event":"unsubscribe-status","success":[{"symbol":"RY","exchange":"TSX"}]}`)
			client.SetSymbols([]string{remaining})
			expectCommand(test, conn, "subscribe", remaining)
			send(test, conn, `{"event":"subscribe-status","success":[{"symbol":"RY","exchange":"TSX"}]}`)
			expectStats(test, client, 1, 0, 5, 0)
		})
	}
}

func TestMixedMarketConfirmations(test *testing.T) {
	ticks := make(chan aliasTick, 16)
	client, connections := runMock(test, []string{"RY", "RY:TSX"}, time.Minute, func(symbol string, _ time.Time, price float64) error {
		ticks <- aliasTick{symbol, price}
		return nil
	})
	conn := receive(test, connections)
	expectCommand(test, conn, "subscribe", "RY,RY:TSX")
	send(test, conn, `{"event":"subscribe-status","success":[{"symbol":"RY","exchange":"TSX"}]}`)
	send(test, conn, `{"event":"subscribe-status","success":["OTHER","RY:TSX"],"fails":["OTHER"]}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"NYSE","timestamp":1700000000,"price":1}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000,"price":2}`)
	expectStats(test, client, 1, 0, 1, 0)
	send(test, conn, `{"event":"subscribe-status","success":[{"symbol":"RY","exchange":"TSX"},{"symbol":"RY","exchange":"NYSE"}]}`)
	send(test, conn, `{"event":"subscribe-status","success":[{"symbol":"RY","exchange":"LSE"}],"fails":["RY"]}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"LSE","timestamp":1700000000,"price":3}`)
	send(test, conn, `{"event":"price","symbol":"RY:NYSE","exchange":"TSX","timestamp":1700000000,"price":4}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"NYSE","timestamp":1700000000,"price":5}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000,"price":6}`)
	for _, want := range []aliasTick{{"RY:TSX", 2}, {"RY", 5}, {"RY:TSX", 6}} {
		if got := receive(test, ticks); got != want {
			test.Fatalf("got %+v, want %+v", got, want)
		}
	}
	expectStats(test, client, 2, 0, 3, 0)
	client.SetSymbols([]string{"RY"})
	expectCommand(test, conn, "unsubscribe", "RY:TSX")
	send(test, conn, `{"event":"unsubscribe-status","fails":["UNKNOWN"],"success":[{"symbol":"RY","exchange":"TSX"}]}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000,"price":7}`)
	send(test, conn, `{"event":"price","symbol":"RY","exchange":"NYSE","timestamp":1700000000,"price":8}`)
	if got := receive(test, ticks); got != (aliasTick{"RY", 8}) {
		test.Fatalf("bare symbol received another exchange: %+v", got)
	}
	expectStats(test, client, 1, 0, 4, 0)
}

func TestAliasReconciliation(test *testing.T) {
	now := time.Now()
	pending := subscription{state: "subscribe", until: now.Add(ackTimeout)}
	current := subscriptions{"RY": pending, "RY:TSX": pending}
	status := event{Event: "subscribe-status", Success: []instrument{{Symbol: "RY", Exchange: "TSX"}}}
	desired := map[string]bool{"RY": true}
	if !current.acknowledge(status, now) || current["RY"].state != "subscribe" {
		test.Fatal("one confirmation resolved both requests")
	}
	if _, symbols, err := current.next(desired, now); err != nil || len(symbols) != 0 {
		test.Fatal("unsubscribed before the bare market was known")
	}
	for range 2 {
		if !current.acknowledge(status, now) {
			test.Fatal("split or duplicate confirmation interrupted the session")
		}
	}
	if _, symbols, err := current.next(desired, now.Add(ackTimeout)); err != nil || len(symbols) != 0 || len(current) != 1 || current["RY"].canonical != "RY:TSX" {
		test.Fatalf("failed to retain the confirmed bare market: %+v, %v", current, err)
	}
	current["RY:TSX"] = current["RY"]
	if action, symbols, err := current.next(nil, now); err != nil || action != "unsubscribe" || !slices.Equal(symbols, []string{"RY:TSX"}) {
		test.Fatalf("expected one canonical unsubscribe, got %s %v: %v", action, symbols, err)
	}
}

func TestUnresolvedMarketNeverGuessed(test *testing.T) {
	now := time.Now()
	pending := subscription{state: "subscribe", until: now.Add(ackTimeout)}
	current := subscriptions{"RY": pending, "RY:TSX": pending}
	status := event{Event: "subscribe-status", Success: []instrument{{Symbol: "RY:TSX"}, {Symbol: "RY:TSX"}}}
	if !current.acknowledge(status, now) || current["RY"] != pending || current["RY:TSX"].state != "active" {
		test.Fatalf("repeated explicit qualification confirmed the bare market: %+v", current)
	}
	status.Success = []instrument{{Symbol: "RY", Exchange: "NYSE"}, {Symbol: "RY", Exchange: "LSE"}, {Symbol: "RY:TSX"}}
	if !current.acknowledge(status, now) || current["RY"] != pending || current["RY:TSX"].state != "active" {
		test.Fatalf("ambiguous market was guessed: %+v", current)
	}
	status.Fails = []instrument{{Symbol: "RY"}}
	if !current.acknowledge(status, now) || current["RY"].state != "rejected" {
		test.Fatalf("explicit rejection was not honored: %+v", current)
	}
}

func TestCancelAliasDelivery(test *testing.T) {
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	active := subscription{state: "active", canonical: "RY:TSX"}
	current := subscriptions{"RY": active, "RY:TSX": active}
	client := &Client{desired: map[string]bool{"RY": true, "RY:TSX": true}}
	price := event{Symbol: "RY", Exchange: "TSX", Timestamp: "1700000000", Price: "3"}
	calls := 0
	client.deliver(ctx, current, price, func(string, time.Time, float64) error {
		calls++
		cancel()
		return errors.New("cancelled")
	})
	if calls != 1 || client.Stats().Ticks != 0 || client.Stats().EmitErrors != 1 {
		test.Fatalf("cancelled fan-out attempted %d deliveries: %+v", calls, client.Stats())
	}
}
