package stream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestEndpointValidation(test *testing.T) {
	for _, candidate := range []struct{ endpoint, key string }{
		{"ws://example.org", ""}, {"ws://127.0.0.1", "private"},
		{"ws://localhost/?APIKEY=private", ""}, {"wss://example.org", ""},
		{"https://example.org", "private"}, {"wss://private@example.org", "private"},
		{"wss://example.org/%xx?private", "private"}, {"wss://example.org/?apikey=private", "private"},
	} {
		_, err := New(candidate.endpoint, candidate.key)
		if err == nil || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "://") {
			test.Fatal("invalid endpoint accepted or sensitive details disclosed")
		}
	}
	for _, endpoint := range []string{"ws://localhost", "ws://[::1]:8090/feed", "ws://127.0.0.1"} {
		if _, err := New(endpoint, ""); err != nil {
			test.Fatal(err)
		}
	}
	client, err := New("wss://ws.twelvedata.com/v1/quotes/price?foo=bar", "sample +&=%")
	if err != nil {
		test.Fatal(err)
	}
	address, err := url.Parse(client.address)
	if err != nil || address.Query().Get("apikey") != "sample +&=%" || address.Query().Get("foo") != "bar" {
		test.Fatal("incorrect WebSocket query encoding")
	}
}

func receive[Value any](test *testing.T, queue <-chan Value) Value {
	test.Helper()
	select {
	case value := <-queue:
		return value
	case <-time.After(4 * time.Second):
		test.Fatal("timed out waiting for the client")
		var zero Value
		return zero
	}
}

func runMock(test *testing.T, symbols []string, heartbeat time.Duration, emit func(string, time.Time, float64) error) (*Client, <-chan *websocket.Conn) {
	test.Helper()
	ctx, cancel := context.WithCancel(test.Context())
	connections := make(chan *websocket.Conn)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(response, request, nil)
		if err != nil {
			test.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		select {
		case connections <- conn:
			<-ctx.Done()
		case <-ctx.Done():
		}
	}))
	client, err := New("ws"+strings.TrimPrefix(server.URL, "http"), "")
	if err != nil {
		cancel()
		server.Close()
		test.Fatal(err)
	}
	client.heartbeat = heartbeat
	client.SetSymbols(symbols)
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx, emit)
	}()
	test.Cleanup(func() {
		cancel()
		server.Close()
		receive(test, done)
		if stats := client.Stats(); stats.Connected || stats.Subscribed != 0 {
			test.Fatalf("stale stats after shutdown: %+v", stats)
		}
	})
	return client, connections
}

func expectCommand(test *testing.T, conn *websocket.Conn, action, symbols string) {
	test.Helper()
	var command struct {
		Action string `json:"action"`
		Params struct {
			Symbols string `json:"symbols"`
		} `json:"params"`
	}
	if err := conn.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		test.Fatal(err)
	}
	if err := conn.ReadJSON(&command); err != nil {
		test.Fatal(err)
	}
	if command.Action != action || command.Params.Symbols != symbols {
		test.Fatalf("got %s %q, want %s %q", command.Action, command.Params.Symbols, action, symbols)
	}
}

func send(test *testing.T, conn *websocket.Conn, frame string) {
	test.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(4 * time.Second)); err != nil {
		test.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
		test.Fatal(err)
	}
}

func expectStats(test *testing.T, client *Client, subscribed, rejected, ticks, reconnects int) {
	test.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		stats := client.Stats()
		if stats.Connected && stats.Subscribed == subscribed && stats.Rejected == rejected && stats.Ticks == ticks && stats.Reconnects == reconnects {
			return
		}
		if time.Now().After(deadline) {
			test.Fatalf("unexpected client stats: %+v", stats)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReconcileAndReconnect(test *testing.T) {
	type tick struct {
		symbol string
		time   time.Time
		price  float64
	}
	ticks := make(chan tick, 8)
	symbols := []string{" btc/usd ", "BTC/USD", "BAD", "EVAL:A", "eval:B", "AAPL,EVAL:C", ""}
	client, connections := runMock(test, symbols, time.Minute, func(symbol string, timestamp time.Time, price float64) error {
		ticks <- tick{symbol, timestamp, price}
		return nil
	})
	symbols[0] = "MODIFIED"
	first := receive(test, connections)
	expectCommand(test, first, "subscribe", "BAD,BTC/USD")
	send(test, first, `{"event":"subscribe-status","status":"warning","success":[{"symbol":"BTC/USD"}],"fails":[{"symbol":"BAD"}]}`)
	expectStats(test, client, 1, 1, 0, 0)
	send(test, first, `{`)
	send(test, first, `{"event":"price","symbol":"BTC/USD","timestamp":1700000000,"price":"NaN"}`)
	send(test, first, `{"event":"price","symbol":"BTC/USD","timestamp":1700000000,"price":0}`)
	send(test, first, `{"event":"price","symbol":"BTC/USD","timestamp":1700000000000000,"price":5}`)
	send(test, first, `{"event":"price","symbol":"EVAL:A","timestamp":1700000000,"price":100}`)
	for _, price := range []float64{10, 10, 9} {
		send(test, first, fmt.Sprintf(`{"event":"price","symbol":"BTC/USD","timestamp":1700000000,"price":%g}`, price))
		if got := receive(test, ticks); got != (tick{"BTC/USD", time.Unix(1700000000, 0).UTC(), price}) {
			test.Fatalf("incorrect tick: %+v", got)
		}
	}
	client.SetSymbols([]string{"RY:TSX"})
	expectCommand(test, first, "unsubscribe", "BTC/USD")
	send(test, first, `{"event":"unsubscribe-status","status":"ok","success":["BTC/USD"]}`)
	expectCommand(test, first, "subscribe", "RY:TSX")
	send(test, first, `{"event":"subscribe-status","status":"ok","success":[{"symbol":"RY","exchange":"TSX"}]}`)
	send(test, first, `{"event":"price","symbol":"BTC/USD","timestamp":1700000000,"price":42}`)
	send(test, first, `{"event":"price","symbol":"RY","exchange":"TSX","timestamp":1700000000123,"price":"123.45"}`)
	if got := receive(test, ticks); got != (tick{"RY:TSX", time.UnixMilli(1700000000123).UTC(), 123.45}) {
		test.Fatalf("incorrect qualified tick: %+v", got)
	}
	expectStats(test, client, 1, 0, 4, 0)
	if err := first.Close(); err != nil {
		test.Fatal(err)
	}
	second := receive(test, connections)
	expectCommand(test, second, "subscribe", "RY:TSX")
	send(test, second, `{"event":"subscribe-status","status":"ok","success":[{"symbol":"RY:TSX"}]}`)
	expectStats(test, client, 1, 0, 4, 1)
	client.SetSymbols(nil)
	expectCommand(test, second, "unsubscribe", "RY:TSX")
	send(test, second, `{"event":"unsubscribe-status","status":"error","fails":["RY:TSX"]}`)
	third := receive(test, connections)
	client.SetSymbols([]string{"EUR/USD"})
	expectCommand(test, third, "subscribe", "EUR/USD")
	send(test, third, `{"event":"subscribe-status","status":"ok","success":["EUR/USD"]}`)
	expectStats(test, client, 1, 0, 4, 2)
}

func TestLateSubscribeRejectionKeepsHealthyFeed(test *testing.T) {
	client, connections := runMock(test, []string{"GOOD"}, time.Minute, func(string, time.Time, float64) error { return nil })
	conn := receive(test, connections)
	expectCommand(test, conn, "subscribe", "GOOD")
	send(test, conn, `{"event":"subscribe-status","success":["GOOD"]}`)
	expectStats(test, client, 1, 0, 0, 0)
	client.SetSymbols([]string{"GOOD", "BAD"})
	expectCommand(test, conn, "subscribe", "BAD")
	client.SetSymbols([]string{"GOOD"})
	expectCommand(test, conn, "unsubscribe", "BAD")
	send(test, conn, `{"event":"subscribe-status","status":"warning","fails":[{"symbol":"BAD"}]}`)
	send(test, conn, `{"event":"price","symbol":"GOOD","price":1,"timestamp":1700000000}`)
	expectStats(test, client, 1, 0, 1, 0)
	send(test, conn, `{"event":"unsubscribe-status","success":["BAD"]}`)
	client.SetSymbols([]string{"GOOD", "BAD"})
	expectCommand(test, conn, "subscribe", "BAD")
}

func TestConnectionErrorRetriesDesiredSymbols(test *testing.T) {
	client, connections := runMock(test, []string{"GOOD"}, time.Minute, func(string, time.Time, float64) error { return nil })
	conn := receive(test, connections)
	expectCommand(test, conn, "subscribe", "GOOD")
	send(test, conn, `{"event":"subscribe-status","success":["GOOD"]}`)
	expectStats(test, client, 1, 0, 0, 0)
	send(test, conn, `{"event":"error","message":"connection lost"}`)
	expectCommand(test, receive(test, connections), "subscribe", "GOOD")
}

func TestBackpressureAndConcurrentChanges(test *testing.T) {
	const count = 1000
	started := make(chan struct{})
	resume := make(chan struct{})
	prices := make(chan float64, count)
	first := true
	client, connections := runMock(test, []string{"EUR/USD"}, 100*time.Millisecond, func(_ string, _ time.Time, price float64) error {
		if first {
			first = false
			close(started)
			select {
			case <-resume:
			case <-test.Context().Done():
			}
			return errors.New("temporarily backpressured")
		}
		prices <- price
		return nil
	})
	conn := receive(test, connections)
	expectCommand(test, conn, "subscribe", "EUR/USD")
	send(test, conn, `{"event":"subscribe-status","status":"ok","success":["EUR/USD"]}`)
	for index := 1; index <= count; index++ {
		send(test, conn, fmt.Sprintf(`{"event":"price","symbol":"EUR/USD","timestamp":1700000000,"price":%d}`, index))
	}
	receive(test, started)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 50 {
				client.SetSymbols([]string{"EUR/USD", "eval:test"})
				_ = client.Stats()
			}
		})
	}
	group.Wait()
	expectCommand(test, conn, "heartbeat", "")
	close(resume)
	for index := 1; index <= count; index++ {
		if got := receive(test, prices); got != float64(index) {
			test.Fatalf("price %g, expected %d", got, index)
		}
	}
	expectStats(test, client, 1, 0, count, 0)
	if client.Stats().EmitErrors != 1 {
		test.Fatal("missing downstream error")
	}
}

func TestBatchRetryAndTimeout(test *testing.T) {
	current := make(subscriptions)
	desired := make(map[string]bool)
	for index := range batchSize + 1 {
		desired[fmt.Sprintf("XYZ%04d", index)] = true
	}
	now := time.Now()
	action, symbols, err := current.next(desired, now)
	if err != nil || action != "subscribe" || len(symbols) != batchSize {
		test.Fatalf("invalid first batch: %s %d %v", action, len(symbols), err)
	}
	for _, symbol := range symbols {
		current[symbol] = subscription{state: "active"}
	}
	_, remaining, err := current.next(desired, now)
	if err != nil || len(remaining) != 1 {
		test.Fatal("missing final batch")
	}
	current[remaining[0]] = subscription{state: "subscribe", until: now.Add(ackTimeout)}
	if action, retry, err := current.next(desired, now.Add(ackTimeout)); err != nil || action != "subscribe" || !slices.Equal(retry, remaining) {
		test.Fatalf("missing acknowledgement disrupted active subscriptions: %v %v %v", action, retry, err)
	}
	current[remaining[0]] = subscription{state: "subscribe", until: now.Add(ackTimeout)}
	current.acknowledge(event{Event: "subscribe-status", Fails: []instrument{{Symbol: remaining[0]}}}, now)
	if _, retry, err := current.next(desired, now); err != nil || len(retry) != 0 {
		test.Fatal("rejected symbols should not cause a tight loop")
	}
	if _, retry, err := current.next(desired, now.Add(retryDelay)); err != nil || !slices.Equal(retry, remaining) {
		test.Fatal("expected only the rejected symbol to be retried")
	}
	desired["NEW"] = true
	if _, next, err := current.next(desired, now.Add(retryDelay)); err != nil || !slices.Equal(next, []string{"NEW"}) {
		test.Fatal("retries must not starve new symbols")
	}
}

func TestUnresponsiveSessionNeedsReconnect(test *testing.T) {
	now := time.Now()
	for _, state := range []string{"subscribe", "unsubscribe"} {
		current := subscriptions{"BTC/USD": {state: state, until: now}}
		if _, _, err := current.next(map[string]bool{"BTC/USD": true}, now); err == nil {
			test.Fatalf("silent session with expired %s was kept", state)
		}
	}
}

func TestSharedUnsubscribeStatus(test *testing.T) {
	now := time.Now()
	current := subscriptions{"MSFT": {state: "unsubscribe", until: now.Add(ackTimeout), subscribePending: true}}
	status := event{Event: "subscribe-status", Status: "ok", Success: []instrument{{Symbol: "MSFT"}}}
	if !current.acknowledge(status, now) || current["MSFT"].state != "unsubscribe" {
		test.Fatal("late subscribe confirmation masked an outstanding unsubscribe")
	}
	if !current.acknowledge(status, now) || len(current) != 0 {
		test.Fatal("unsubscribe confirmation was not applied")
	}
	current["MSFT"] = subscription{state: "subscribe", until: now.Add(ackTimeout)}
	status.Event = "unsubscribe-status"
	if !current.acknowledge(status, now) || current["MSFT"].state != "subscribe" {
		test.Fatal("late unsubscribe confirmation overwrote a newer subscribe")
	}
	current["MSFT"] = subscription{state: "unsubscribe", until: now.Add(ackTimeout), subscribePending: true}
	failure := event{Event: "subscribe-status", Fails: []instrument{{Symbol: "MSFT"}}}
	if !current.acknowledge(failure, now) || current["MSFT"].state != "unsubscribe" || current["MSFT"].subscribePending {
		test.Fatal("late rejection must leave only the unsubscribe outstanding")
	}
	failure.Event = "unsubscribe-status"
	if current.acknowledge(failure, now) {
		test.Fatal("a failed unsubscribe still requires a reconnect")
	}
}
