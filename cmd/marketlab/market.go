package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/market/simulator/feed"
)

type record map[string]any

func (item record) date() string {
	date, _ := item["date"].(string)
	return date
}

type snapshot struct {
	Candles  map[string][]record `json:"candles"`
	Earnings map[string]struct {
		Reports []record `json:"earnings"`
	} `json:"earnings"`
}

func load(data []byte) (*snapshot, error) {
	var market snapshot
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if !json.Valid(data) || decoder.Decode(&market) != nil || len(market.Candles) == 0 {
		return nil, errors.New("invalid market fixture")
	}
	for _, candles := range market.Candles {
		if !newestFirst(candles) {
			return nil, errors.New("invalid candle date")
		}
	}
	for _, earnings := range market.Earnings {
		if !newestFirst(earnings.Reports) {
			return nil, errors.New("invalid earnings date")
		}
	}
	return &market, nil
}

func newestFirst(rows []record) bool {
	for _, row := range rows {
		if _, err := time.Parse(time.DateOnly, row.date()); err != nil {
			return false
		}
	}
	slices.SortStableFunc(rows, func(left, right record) int { return cmp.Compare(right.date(), left.date()) })
	return true
}

func (market *snapshot) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", "GET")
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if request.URL.Path == "/feed" {
		feed.Handler(func(_ string, _, second int64) float64 {
			return 99.75 + 0.5*float64(second%2)
		}).ServeHTTP(writer, request)
		return
	}
	query := request.URL.Query()
	symbol := strings.ToUpper(strings.TrimSpace(query.Get("symbol")))
	response := market.lookup(request.URL.Path, symbol, query)
	writer.Header().Set("Content-Type", "application/json")
	if response == nil {
		writer.WriteHeader(http.StatusNotFound)
		response = map[string]any{"status": "error", "code": http.StatusNotFound, "message": "No data available"}
	}
	_ = json.NewEncoder(writer).Encode(response)
}

func (market *snapshot) lookup(path, symbol string, query url.Values) any {
	column, output := "close", "close"
	switch path {
	case "/earnings":
		earnings := market.Earnings[symbol]
		if len(earnings.Reports) == 0 {
			return nil
		}
		return earnings
	case "/time_series":
	case "/sma", "/rsi":
		output = strings.TrimPrefix(path, "/")
		column = output + "_" + query.Get("time_period")
	default:
		return nil
	}
	if interval := query.Get("interval"); interval != "" && interval != "1day" {
		return nil
	}
	if series := query.Get("series_type"); series != "" && series != "close" {
		return nil
	}
	limit := len(market.Candles[symbol])
	if size := query.Get("outputsize"); size != "" {
		count, err := strconv.Atoi(size)
		if err != nil || count < 1 {
			return nil
		}
		limit = min(limit, count)
	}
	start, _, _ := strings.Cut(query.Get("start_date"), "T")
	end, _, _ := strings.Cut(query.Get("end_date"), "T")
	values := make([]map[string]string, 0, limit)
	for _, row := range market.Candles[symbol] {
		date := row.date()
		value, ok := row[column].(json.Number)
		if !ok || date < start || (end != "" && date > end) {
			continue
		}
		values = append(values, map[string]string{"datetime": date, output: value.String()})
		if len(values) == limit {
			break
		}
	}
	if len(values) == 0 {
		return nil
	}
	return map[string]any{"status": "ok", "meta": map[string]string{"symbol": symbol, "interval": "1day"}, "values": values}
}
