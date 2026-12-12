package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func fixture(test *testing.T) *snapshot {
	test.Helper()
	market, err := load([]byte(`{
		"candles": {"TEST/USD": [
			{"date":"2025-01-02","close":12.300,"rsi_14":0,"sma_20":11},
			{"date":"2025-01-01","close":10,"rsi_14":null},
			{"date":"2025-01-03","close":13,"rsi_14":60,"sma_20":12}
		]},
		"earnings": {"TEST": {"earnings": [
			{"date":"2024-07-02","difference":-1},
			{"date":"2024-10-01","difference":2,"eps_actual":3.21}
		]}}
	}`))
	if err != nil {
		test.Fatal(err)
	}
	return market
}

func TestInvalidSnapshot(test *testing.T) {
	for _, data := range []string{`{`, `{}`, `{"candles":{"TEST":[{"date":"2025-02-29"}]}}`} {
		if _, err := load([]byte(data)); err == nil {
			test.Fatalf("accepted invalid fixture %s", data)
		}
	}
}

func TestSnapshotRequests(test *testing.T) {
	market := fixture(test)
	for _, check := range []struct {
		path string
		key  string
		want string
	}{
		{"/time_series?symbol=test%2Fusd&interval=1day&outputsize=2", "values", `[{"datetime":"2025-01-03","close":"13"},{"datetime":"2025-01-02","close":"12.300"}]`},
		{"/sma?symbol=TEST/USD&time_period=20&end_date=2025-01-02T23:59:59&outputsize=1", "values", `[{"datetime":"2025-01-02","sma":"11"}]`},
		{"/rsi?symbol=TEST/USD&time_period=14&series_type=close", "values", `[{"datetime":"2025-01-03","rsi":"60"},{"datetime":"2025-01-02","rsi":"0"}]`},
		{"/earnings?symbol=TEST", "earnings", `[{"date":"2024-10-01","difference":2,"eps_actual":3.21},{"date":"2024-07-02","difference":-1}]`},
	} {
		response := httptest.NewRecorder()
		market.ServeHTTP(response, httptest.NewRequest(http.MethodGet, check.path, nil))
		var result map[string]any
		var want []any
		if err := json.Unmarshal([]byte(check.want), &want); err != nil {
			test.Fatal(err)
		}
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil || !reflect.DeepEqual(result[check.key], want) {
			test.Errorf("%s: %d %s", check.path, response.Code, response.Body)
		}
	}
}

func TestMissingData(test *testing.T) {
	market := fixture(test)
	for _, path := range []string{
		"/earnings?symbol=TEST/USD", "/time_series?symbol=MISSING", "/time_series?symbol=TEST/USD&interval=1min",
		"/time_series?symbol=TEST/USD&start_date=2025-02-01", "/sma?symbol=TEST/USD&time_period=10",
		"/rsi?symbol=TEST/USD&time_period=14&series_type=open", "/unknown?symbol=TEST",
	} {
		response := httptest.NewRecorder()
		market.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		var result struct {
			Status string `json:"status"`
			Code   int    `json:"code"`
		}
		if response.Code != http.StatusNotFound || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Status != "error" || result.Code != response.Code {
			test.Errorf("%s: %d %s", path, response.Code, response.Body)
		}
	}
}

func TestFeed(test *testing.T) {
	server := httptest.NewServer(fixture(test))
	defer server.Close()
	dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	conn, response, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/feed", nil)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	start := time.Now()
	if err := conn.SetReadDeadline(start.Add(8 * time.Second)); err != nil {
		test.Fatal(err)
	}
	type frame struct {
		Event     string  `json:"event"`
		Status    string  `json:"status"`
		Symbol    string  `json:"symbol"`
		Timestamp int64   `json:"timestamp"`
		Price     float64 `json:"price"`
		Success   []struct {
			Symbol string `json:"symbol"`
		} `json:"success"`
	}
	read := func() frame {
		test.Helper()
		var message frame
		if err := conn.ReadJSON(&message); err != nil {
			test.Fatal(err)
		}
		return message
	}
	request := func(payload string) frame {
		test.Helper()
		if err := conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			test.Fatal(err)
		}
		for {
			if message := read(); message.Event != "price" {
				return message
			}
		}
	}
	if reply := request(`{"action":"heartbeat"}`); reply.Event != "heartbeat" || reply.Status != "ok" {
		test.Fatalf("heartbeat: %+v", reply)
	}
	reply := request(`{"action":"subscribe","params":{"symbols":"B, A"}}`)
	if reply.Event != "subscribe-status" || reply.Status != "ok" || len(reply.Success) != 2 || reply.Success[0].Symbol != "B" || reply.Success[1].Symbol != "A" {
		test.Fatalf("subscribe: %+v", reply)
	}
	for _, symbol := range []string{"A", "B"} {
		message := read()
		if message.Event != "price" || message.Symbol != symbol || message.Timestamp < start.Unix() || message.Timestamp > time.Now().Unix() || message.Price <= 0 {
			test.Fatalf("unexpected price: %+v", message)
		}
	}
	reply = request(`{"action":"unsubscribe","params":{"symbols":"A"}}`)
	if reply.Event != "unsubscribe-status" || reply.Status != "ok" || len(reply.Success) != 1 || reply.Success[0].Symbol != "A" {
		test.Fatalf("unsubscribe: %+v", reply)
	}
	if next := read(); next.Event != "price" || next.Symbol != "B" {
		test.Fatalf("unexpected price after unsubscribe: %+v", next)
	}
}
