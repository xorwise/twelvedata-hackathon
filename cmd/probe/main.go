package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	count := flag.Int("n", 8, "number of frames to inspect")
	market := flag.Bool("twelve", false, "sample only message keys and clock offsets for two live instruments")
	flag.Parse()
	if *count < 1 {
		log.Fatal("n must be positive")
	}
	endpoint := os.Getenv("FEED_URL")
	subscription := os.Getenv("FEED_SUBSCRIBE")
	if *market {
		data, err := os.ReadFile(os.Getenv("TWELVE_DATA_API_KEY_FILE"))
		if err != nil || len(strings.TrimSpace(string(data))) == 0 {
			log.Fatal("provide TWELVE_DATA_API_KEY_FILE for -twelve")
		}
		endpoint = "wss://ws.twelvedata.com/v1/quotes/price?apikey=" + url.QueryEscape(strings.TrimSpace(string(data)))
		subscription = `{"action":"subscribe","params":{"symbols":"BTC/USD,EUR/USD"}}`
	}
	if endpoint == "" {
		if subscription != "" {
			log.Fatal("FEED_SUBSCRIBE requires an explicit FEED_URL")
		}
		endpoint = "ws://127.0.0.1:8090/feed"
	}
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() == "" {
		log.Fatal("invalid FEED_URL")
	}
	local := address.Scheme == "ws" && address.Hostname() == "127.0.0.1"
	if address.Scheme != "wss" && !local {
		log.Fatal("expected wss:// or local ws://127.0.0.1")
	}
	if err := inspect(endpoint, subscription, *count); err != nil {
		log.Fatal(err)
	}
}

func inspect(endpoint, subscription string, count int) error {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, response, err := dialer.Dial(endpoint, nil)
	if err != nil {
		if response != nil {
			_ = response.Body.Close()
			return fmt.Errorf("WebSocket upgrade failed: HTTP %d", response.StatusCode)
		}
		return fmt.Errorf("WebSocket connection failed (%T)", err)
	}
	defer func() { _ = conn.Close() }()
	if server, err := http.ParseTime(response.Header.Get("Date")); err == nil {
		fmt.Printf("upgrade clock offset: %v\n", time.Since(server).Round(time.Millisecond))
	}
	conn.SetReadLimit(4 << 20)
	if subscription != "" {
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte(subscription)); err != nil {
			return fmt.Errorf("subscription write failed (%T)", err)
		}
	}
	start := time.Now()
	previous := make(map[string]time.Time)
	if err := conn.SetReadDeadline(start.Add(15 * time.Second)); err != nil {
		return err
	}
	for index := 1; index <= count; index++ {
		kind, data, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("received %d/%d frames before read failed (%T)", index-1, count, err)
		}
		var fields map[string]json.RawMessage
		fmt.Printf("%d +%v bytes=%d ", index, time.Since(start), len(data))
		switch {
		case kind == websocket.BinaryMessage:
			fmt.Println("binary")
		case json.Unmarshal(data, &fields) == nil && fields != nil:
			var symbol string
			if json.Unmarshal(fields["symbol"], &symbol) == nil && (symbol == "BTC/USD" || symbol == "EUR/USD") && string(fields["event"]) == `"price"` {
				now := time.Now()
				fmt.Printf("symbol=%s ", symbol)
				if last := previous[symbol]; !last.IsZero() {
					fmt.Printf("gap=%v ", now.Sub(last).Round(time.Millisecond))
				}
				previous[symbol] = now
			}
			var seconds int64
			if json.Unmarshal(fields["timestamp"], &seconds) == nil && seconds > 0 {
				stamp := time.Unix(seconds, 0)
				if seconds >= 1_000_000_000_000 {
					stamp = time.UnixMilli(seconds)
				}
				fmt.Printf("age=%v minute_aligned=%v ", time.Since(stamp).Round(time.Millisecond), stamp.Equal(stamp.Truncate(time.Minute)))
			}
			fmt.Printf("keys=%q\n", slices.Sorted(maps.Keys(fields)))
		case json.Valid(data):
			fmt.Println("JSON array or scalar")
		default:
			fmt.Println("non-JSON text")
		}
	}
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	return nil
}
