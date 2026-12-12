package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (mock roundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	return mock(req)
}

func TestLinearCandles(test *testing.T) {
	now := time.Date(2026, 12, 12, 16, 20, 42, 0, time.FixedZone("local", 7*3600))
	last := time.Date(2026, 12, 12, 9, 14, 0, 0, time.UTC)
	api := newClient("mock-key")
	var calls []string
	api.http.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		path := req.URL.Path
		calls = append(calls, path)
		query := req.URL.Query()
		if req.URL.Scheme != "https" || req.URL.Host != "api.twelvedata.com" || req.Method != http.MethodGet ||
			req.Header.Get("Authorization") != "apikey mock-key" || strings.Contains(req.URL.String(), "mock-key") ||
			query.Get("symbol") != "BTC/USD" || query.Get("interval") != "1min" || query.Get("timezone") != "UTC" ||
			query.Get("dp") != "11" || query.Get("end_date") != "2026-12-12T09:14:59" || query.Get("outputsize") != "1024" {
			test.Fatal("wrong authentication, origin or candle window")
		}
		if path != "/time_series" && (query.Get("include_ohlc") != "true" || query.Get("series_type") != "close") {
			test.Fatal("missing close parameters")
		}
		var rows []map[string]any
		for index := 0; index < burnIn+samples; index++ {
			price := float64(20_000 + index)
			values := map[string]any{
				"datetime": last.Add(time.Duration(index-burnIn-samples+1) * time.Minute).Format(time.DateTime),
				"close":    fmt.Sprintf("%.11f", price),
			}
			switch path {
			case "/sma", "/ema":
				values[path[1:]] = price - 4
			case "/rsi":
				values["rsi"] = "100"
			case "/roc":
				values["roc"] = 900 / (price - 9)
			case "/macd":
				values["macd"], values["macd_signal"], values["macd_hist"] = 7, 7, 0
			case "/bbands":
				middle := price - 9.5
				values["upper_band"], values["middle_band"], values["lower_band"] = middle+math.Sqrt(133), middle, middle-math.Sqrt(133)
			}
			rows = append(rows, values)
		}
		if path == "/time_series" {
			slices.Reverse(rows)
		}
		var body bytes.Buffer
		if err := json.NewEncoder(&body).Encode(map[string]any{
			"status": "ok", "meta": map[string]string{"symbol": symbol, "interval": interval}, "values": rows,
		}); err != nil {
			test.Fatal(err)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(&body)}, nil
	})
	var report strings.Builder
	if err := check(api, now, &report); err != nil {
		test.Fatal(err, report.String())
	}
	if !slices.Equal(calls, []string{"/time_series", "/sma", "/ema", "/rsi", "/roc", "/macd", "/bbands"}) ||
		strings.Count(report.String(), " matched=256 unmatched=0 over_limit=0") != 10 || strings.Contains(report.String(), "mock-key") {
		test.Fatal("unexpected call set or output counts")
	}
}

func TestComparison(test *testing.T) {
	spec, err := indicator.Parse([]byte(`{"name":"sma","interval":"1min"}`))
	if err != nil {
		test.Fatal(err)
	}
	reference := make([]row, burnIn)
	reference = append(reference,
		row{"close": []byte(`100`), "sma": []byte(`80`)},
		row{"close": []byte(`100`), "sma": []byte(`"0.00000000001"`)},
		row{"close": []byte(`100`), "sma": []byte(`0`)},
		row{"close": []byte(`101`), "sma": []byte(`100`)},
		row{"close": []byte(`100`), "sma": []byte(`"NaN"`)}, nil,
	)
	closes := make([]float64, len(reference))
	for index := range closes {
		closes[index] = 100
	}
	result := compare(spec, closes, reference)
	if len(result.absolute) != 3 || len(result.relative) != 2 || result.over != 3 || result.absolute[0] != 20 ||
		result.relative[0] != 25 || result.relative[1] < 9e14 {
		test.Fatalf("bad reference denominator or unmatched handling: %+v", result)
	}
	if stats("abs", []float64{10, 4, 1, 2}) != "abs_p50=3 abs_max=10" || stats("abs", nil) != "abs_p50=n/a abs_max=n/a" {
		test.Fatal("incorrect median, maximum or empty report")
	}
}

func TestFailuresArePrivateAndNeverRetried(test *testing.T) {
	for _, status := range []int{200, 302, 429, 500} {
		calls := 0
		api := newClient("mock-key")
		api.http.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Location": {"https://example.invalid/mock-key"}},
				Body:       io.NopCloser(strings.NewReader(`{"status":"error","message":"mock-key"}`)),
			}, nil
		})
		var report strings.Builder
		err := check(api, time.Now(), &report)
		if err == nil || calls != 1 || strings.Contains(err.Error(), "mock-key") || report.Len() != 0 {
			test.Fatalf("unsafe failure for HTTP %d", status)
		}
	}
}
