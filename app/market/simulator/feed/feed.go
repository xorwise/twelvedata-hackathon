package feed

import (
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type command struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

type Handler func(symbol string, tick, second int64) float64

func (price Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	conn, err := upgrader.Upgrade(writer, request, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	conn.SetReadLimit(64 << 10)
	commands := make(chan command)
	done := make(chan struct{})
	defer close(done)
	go func() {
		defer close(commands)
		for {
			var message command
			if conn.ReadJSON(&message) != nil {
				return
			}
			select {
			case commands <- message:
			case <-done:
				return
			}
		}
	}()

	symbols := make(map[string]int64)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case message, open := <-commands:
			if !open || !send(conn, apply(symbols, message)) {
				return
			}
		case <-ticker.C:
			second := time.Now().Unix()
			for _, symbol := range slices.Sorted(maps.Keys(symbols)) {
				value := price(symbol, symbols[symbol], second)
				if !send(conn, map[string]any{"event": "price", "symbol": symbol, "timestamp": second, "price": value}) {
					return
				}
				symbols[symbol]++
			}
		}
	}
}

func apply(symbols map[string]int64, message command) map[string]any {
	switch message.Action {
	case "heartbeat":
		return map[string]any{"event": "heartbeat", "status": "ok"}
	case "subscribe", "unsubscribe":
		success := make([]map[string]string, 0)
		for raw := range strings.SplitSeq(message.Params.Symbols, ",") {
			symbol := strings.ToUpper(strings.TrimSpace(raw))
			if symbol == "" {
				continue
			}
			if message.Action == "subscribe" {
				if _, subscribed := symbols[symbol]; !subscribed {
					symbols[symbol] = 0
				}
			} else {
				delete(symbols, symbol)
			}
			success = append(success, map[string]string{"symbol": symbol})
		}
		return map[string]any{"event": message.Action + "-status", "status": "ok", "success": success, "fails": []string{}}
	default:
		return map[string]any{"event": "status", "status": "error"}
	}
}

func send(conn *websocket.Conn, message any) bool {
	return conn.SetWriteDeadline(time.Now().Add(3*time.Second)) == nil && conn.WriteJSON(message) == nil
}
