package simulator

import (
	"encoding/json"
	"hash/crc32"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/market/simulator/feed"
)

func New() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /feed", feed.Handler(func(symbol string, tick, _ int64) float64 {
		return price(phase(symbol), tick)
	}))
	mux.HandleFunc("GET /", rest)
	return mux
}

func phase(symbol string) float64 {
	return float64(crc32.ChecksumIEEE([]byte(symbol))%360) * math.Pi / 180
}

func price(offset float64, tick int64) float64 {
	path := [...]float64{99.23, 99.68, 100.43, 101.05, 100.62, 100.92, 100.18, 99.55, 99.84, 99.13, 98.72, 98.98}
	value := path[tick%int64(len(path))] + 0.19*math.Sin(offset+0.67*float64(tick))
	return math.Round(value*100) / 100
}

func rest(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	symbol := strings.ToUpper(strings.TrimSpace(query.Get("symbol")))
	now := time.Now().UTC()
	start, startOK := boundary(query.Get("start_date"), time.Unix(0, 0), false)
	end, endOK := boundary(query.Get("end_date"), now, true)
	if end.After(now) {
		end = now
	}
	var response any
	if symbol != "" && startOK && endOK && !start.After(end) {
		switch request.URL.Path {
		case "/earnings":
			response = map[string]any{"earnings": []map[string]any{{"date": end.AddDate(0, 0, -1).Format(time.DateOnly), "surprise_prc": 14.5}}}
		case "/press_releases":
			items := []map[string]string{}
			if page := query.Get("page"); page == "" || page == "1" {
				stamp := end.Format(time.RFC3339)
				items = append(items, map[string]string{"id": symbol + ":" + stamp, "datetime": stamp, "title": "Demo: " + symbol + " reports quarterly results"})
			}
			response = map[string]any{"press_releases": items}
		case "/time_series", "/sma", "/rsi", "/ema", "/roc":
			response = series(strings.TrimPrefix(request.URL.Path, "/"), symbol, query, start, end, now)
		}
	}
	writer.Header().Set("Content-Type", "application/json")
	if response == nil {
		writer.WriteHeader(http.StatusNotFound)
		response = map[string]any{"status": "error", "code": http.StatusNotFound, "message": "No demo data available"}
	}
	_ = json.NewEncoder(writer).Encode(response)
}

func boundary(raw string, fallback time.Time, end bool) (time.Time, bool) {
	if raw == "" {
		return fallback, true
	}
	for _, layout := range []string{time.DateOnly, time.DateTime, "2006-01-02T15:04:05", time.RFC3339} {
		if stamp, err := time.Parse(layout, raw); err == nil {
			if layout == time.DateOnly && end {
				stamp = stamp.Add(24*time.Hour - time.Second)
			}
			return stamp.UTC(), stamp.Unix() >= 0
		}
	}
	return time.Time{}, false
}

func series(endpoint, symbol string, query url.Values, start, end, now time.Time) any {
	interval := query.Get("interval")
	if interval == "" {
		interval = "1day"
	}
	width := map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour, "1day": 24 * time.Hour}[interval]
	if seriesType := query.Get("series_type"); width == 0 || seriesType != "" && seriesType != "close" {
		return nil
	}
	count := 64
	if raw := query.Get("outputsize"); raw != "" {
		size, err := strconv.Atoi(raw)
		if err != nil || size < 1 {
			return nil
		}
		count = min(size, 5000)
	}
	var state *indicator.State
	column, warmup := "close", 0
	if endpoint != "time_series" {
		params := map[string]string{"name": endpoint, "interval": interval}
		if period := query.Get("time_period"); period != "" {
			params["time_period"] = period
		}
		raw, _ := json.Marshal(params)
		spec, err := indicator.Parse(raw)
		if err != nil {
			return nil
		}
		state = indicator.New(spec)
		column, warmup = spec.Output, spec.Warmup
	}
	layout := time.DateTime
	if interval == "1day" {
		layout = time.DateOnly
	}
	seconds := int64(width / time.Second)
	last := min(end.Unix()/seconds, now.Unix()/seconds-1)
	first := max(last-int64(count)+1, (start.Unix()+seconds-1)/seconds)
	offset := phase(symbol)
	values := make([]map[string]string, 0, count)
	for tick := max(0, first-int64(warmup)); tick <= last; tick++ {
		value := price(offset, tick)
		if state != nil {
			state.Push(value)
			if !state.Ready || tick < first {
				continue
			}
			value = state.Current
		}
		stamp := time.Unix(tick*seconds, 0).UTC().Format(layout)
		values = append(values, map[string]string{"datetime": stamp, column: strconv.FormatFloat(value, 'f', -1, 64)})
	}
	slices.Reverse(values)
	return map[string]any{"status": "ok", "meta": map[string]string{"symbol": symbol, "interval": interval, "exchange_timezone": "UTC"}, "values": values}
}
