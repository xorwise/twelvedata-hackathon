package stream

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Stats struct {
	Connected  bool `json:"connected"`
	Subscribed int  `json:"subscribed"`
	Rejected   int  `json:"rejected"`
	Ticks      int  `json:"ticks"`
	Reconnects int  `json:"reconnects"`
	DialErrors int  `json:"dial_errors"`
	EmitErrors int  `json:"emit_errors"`
}

type Client struct {
	address   string
	heartbeat time.Duration
	changed   chan struct{}
	mu        sync.Mutex
	desired   map[string]bool
	stats     Stats
}

func New(endpoint, apiKey string) (*Client, error) {
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() == "" || address.User != nil || address.Fragment != "" {
		return nil, errors.New("invalid WebSocket endpoint")
	}
	query, err := url.ParseQuery(address.RawQuery)
	if err != nil {
		return nil, errors.New("invalid WebSocket query")
	}
	for key := range query {
		switch strings.ToLower(key) {
		case "apikey", "api_key", "api-key", "authorization", "token":
			return nil, errors.New("provide the WebSocket API key separately")
		}
	}
	host := address.Hostname()
	loopback := net.ParseIP(host).IsLoopback() || strings.EqualFold(host, "localhost")
	switch {
	case address.Scheme == "wss" && strings.TrimSpace(apiKey) != "":
		query.Set("apikey", apiKey)
		address.RawQuery = query.Encode()
	case address.Scheme == "ws" && loopback && apiKey == "":
	default:
		return nil, errors.New("expected keyed wss or unkeyed loopback ws")
	}
	return &Client{address: address.String(), heartbeat: 10 * time.Second, changed: make(chan struct{}, 1)}, nil
}

func (client *Client) SetSymbols(symbols []string) {
	desired := make(map[string]bool, len(symbols))
	for _, raw := range symbols {
		symbol := strings.ToUpper(strings.TrimSpace(raw))
		if symbol != "" && len(symbol) <= 96 && !strings.HasPrefix(symbol, "EVAL:") && !strings.ContainsAny(symbol, ",\r\n") {
			desired[symbol] = true
		}
	}
	client.mu.Lock()
	client.desired = desired
	client.mu.Unlock()
	client.notify()
}

func (client *Client) notify() {
	select {
	case client.changed <- struct{}{}:
	default:
	}
}

func (client *Client) Stats() Stats {
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.stats
}

func wait(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (client *Client) Run(ctx context.Context, emit func(symbol string, timestamp time.Time, price float64) error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	backoff := 250 * time.Millisecond
	var nextCommand time.Time
	connectedBefore := false
	for ctx.Err() == nil {
		conn, response, err := dialer.DialContext(ctx, client.address, nil)
		if response != nil {
			_ = response.Body.Close()
		}
		if err != nil {
			client.mu.Lock()
			client.stats.DialErrors++
			client.mu.Unlock()
			if response != nil && response.StatusCode == http.StatusTooManyRequests {
				wait(ctx, time.Until(time.Now().Truncate(time.Minute).Add(time.Minute))+rand.N(time.Second))
				continue
			}
		} else {
			started := time.Now()
			client.mu.Lock()
			client.stats.Connected = true
			if connectedBefore {
				client.stats.Reconnects++
			}
			client.mu.Unlock()
			connectedBefore = true
			client.session(ctx, conn, emit, &nextCommand)
			client.mu.Lock()
			client.stats.Connected = false
			client.stats.Subscribed = 0
			client.stats.Rejected = 0
			client.mu.Unlock()
			if time.Since(started) >= 30*time.Second {
				backoff = 250 * time.Millisecond
			}
		}
		wait(ctx, backoff/2+rand.N(backoff/2))
		backoff = min(2*backoff, 8*time.Second)
	}
}

type event struct {
	Event     string       `json:"event"`
	Status    string       `json:"status"`
	Symbol    string       `json:"symbol"`
	Exchange  string       `json:"exchange"`
	Timestamp json.Number  `json:"timestamp"`
	Price     json.Number  `json:"price"`
	Success   []instrument `json:"success"`
	Fails     []instrument `json:"fails"`
}

func (client *Client) session(ctx context.Context, conn *websocket.Conn, emit func(string, time.Time, float64) error, nextCommand *time.Time) {
	sessionCtx, cancel := context.WithCancel(ctx)
	current := make(subscriptions)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		defer func() { _ = conn.Close() }()
		client.writeLoop(sessionCtx, conn, current, nextCommand)
	}()
	defer func() {
		cancel()
		<-done
	}()
	conn.SetReadLimit(1 << 20)
	for sessionCtx.Err() == nil {
		if err := conn.SetReadDeadline(time.Now().Add(22 * time.Second)); err != nil {
			return
		}
		_, frame, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var message event
		if json.Unmarshal(frame, &message) != nil {
			continue
		}
		switch message.Event {
		case "status", "subscribe-status", "unsubscribe-status":
			client.mu.Lock()
			ok := current.acknowledge(message, time.Now())
			client.mu.Unlock()
			if !ok {
				return
			}
			client.notify()
		case "price":
			client.deliver(sessionCtx, current, message, emit)
		case "error":
			return
		}
	}
}

func (client *Client) deliver(ctx context.Context, current subscriptions, message event, emit func(string, time.Time, float64) error) {
	bare, canonical := identity(message.Symbol, message.Exchange)
	seconds, timeErr := message.Timestamp.Int64()
	price, priceErr := message.Price.Float64()
	if bare == "" || timeErr != nil || seconds < 0 || priceErr != nil || price <= 0 || price > 1e100 {
		return
	}
	timestamp := time.Unix(seconds, 0).UTC()
	if seconds >= 1_000_000_000_000 {
		timestamp = time.UnixMilli(seconds).UTC()
	}
	if timestamp.Year() > 2261 {
		return
	}
	for _, symbol := range [2]string{bare, canonical} {
		for retry := 10 * time.Millisecond; ctx.Err() == nil; retry = min(2*retry, time.Second) {
			client.mu.Lock()
			entry := current[symbol]
			active := client.desired[symbol] && entry.state == "active" && entry.canonical == canonical
			client.mu.Unlock()
			if !active {
				break
			}
			err := emit(symbol, timestamp, price)
			client.mu.Lock()
			if err == nil {
				client.stats.Ticks++
			} else {
				client.stats.EmitErrors++
			}
			client.mu.Unlock()
			if err == nil || !wait(ctx, retry) {
				break
			}
		}
		if bare == canonical {
			return
		}
	}
}
