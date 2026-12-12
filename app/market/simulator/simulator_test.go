package simulator

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/market/stream"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
	_ "modernc.org/sqlite"
)

func TestFeed(test *testing.T) {
	server := httptest.NewServer(New())
	defer server.Close()
	client, err := stream.New("ws"+strings.TrimPrefix(server.URL, "http")+"/feed", "")
	if err != nil {
		test.Fatal(err)
	}
	symbols := []string{"DEMO/USD", "ACME"}
	client.SetSymbols(symbols)
	ctx, cancel := context.WithTimeout(test.Context(), 8*time.Second)
	defer cancel()
	started := time.Now().UTC().Truncate(time.Second)
	prices := make(map[string][]float64)
	client.Run(ctx, func(symbol string, stamp time.Time, value float64) error {
		if stamp.Before(started) || stamp.After(time.Now()) {
			test.Errorf("unexpected wall clock: %s", stamp)
		}
		prices[symbol] = append(prices[symbol], value)
		if len(prices[symbols[0]]) >= 3 && len(prices[symbols[1]]) >= 3 {
			cancel()
		}
		return nil
	})
	for _, symbol := range symbols {
		path := prices[symbol]
		if len(path) != 3 || path[0] >= 100 || path[2] <= 100 {
			test.Errorf("expected an early crossing for %s: %v", symbol, path)
		}
	}
}

func TestPricePath(test *testing.T) {
	offset := phase("DEMO")
	for tick := int64(1); tick < 1000; tick++ {
		value := price(offset, tick)
		if value < 98 || value > 102 || value == price(offset, tick-1) {
			test.Fatalf("unexpected price at tick %d: %f", tick, value)
		}
	}
	if price(offset, 0) == price(offset, 12) && price(offset, 1) == price(offset, 13) {
		test.Error("expected variation between cycles")
	}
}

func TestHistory(test *testing.T) {
	server := httptest.NewServer(New())
	defer server.Close()
	database, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = database.Close() }()
	database.SetMaxOpenConns(1)
	api, err := gateway.New(database, server.URL, "", 100)
	if err != nil {
		test.Fatal(err)
	}
	now := time.Date(2024, 2, 29, 12, 37, 5, 0, time.UTC)
	history := market.History{API: api, Now: func() time.Time { return now }}
	for interval, width := range map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour} {
		bars, err := history.Warmup(test.Context(), "DEMO/USD", interval, 211)
		if err != nil || len(bars) != 512 || bars[len(bars)-1].Start != now.Truncate(width).Add(-width).Unix() {
			test.Fatalf("%s warmup: %d bars, %v", interval, len(bars), err)
		}
	}
	plan, err := rule.Compile(rule.Rule{Name: "Demo", Mode: "daily", Symbols: []string{"ACME"}, Condition: []byte(`{"all":[
		{"left":{"price":{}},"op":"gt","right":{"value":100}},
		{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":10}},
		{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}},
		{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":0}}
	]}`)})
	if err != nil {
		test.Fatal(err)
	}
	hits, err := history.Backtest(test.Context(), plan, 30)
	if err != nil || len(hits) < 2 {
		test.Fatalf("expected repeated daily alerts, got %d: %v", len(hits), err)
	}
	cursor := engine.NewsCursor{Since: now, Through: now}
	items, _, err := history.ReleaseWindow(test.Context(), "ACME", cursor, now)
	if err != nil || len(items) != 1 || !items[0].Time.Equal(now) || !strings.Contains(items[0].News.Title, "ACME") {
		test.Fatalf("unexpected company news: %+v, %v", items, err)
	}
}

func TestClosedCandles(test *testing.T) {
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/time_series?symbol=ANY&outputsize=999999999", nil)
	New().ServeHTTP(response, request)
	var series struct {
		Values []struct {
			Stamp string `json:"datetime"`
		} `json:"values"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &series); err != nil || len(series.Values) != 5000 {
		test.Fatalf("expected a bounded series, got %d: %v", len(series.Values), err)
	}
	if series.Values[0].Stamp >= time.Now().UTC().Format(time.DateOnly) || series.Values[0].Stamp <= series.Values[1].Stamp {
		test.Fatalf("expected closed candles newest first: %v", series.Values[:2])
	}
}
