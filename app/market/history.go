package market

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type API interface {
	Get(context.Context, string, url.Values, time.Duration) ([]byte, error)
}

type History struct {
	API API
	Now func() time.Time
}

func (history History) now() time.Time {
	if history.Now != nil {
		return history.Now().UTC()
	}
	return time.Now().UTC()
}

func number(raw any) (float64, bool) {
	var result float64
	switch value := raw.(type) {
	case float64:
		result = value
	case string:
		numeric, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil {
			return 0, false
		}
		result = numeric
	default:
		return 0, false
	}
	return result, !math.IsNaN(result) && !math.IsInf(result, 0)
}

func field(root any, path string) (float64, bool) {
	for _, part := range strings.Split(path, ".") {
		switch current := root.(type) {
		case map[string]any:
			root = current[part]
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(current) {
				return 0, false
			}
			root = current[index]
		default:
			return 0, false
		}
	}
	return number(root)
}

func (history History) fundamentals(ctx context.Context, symbol, instrument string, paths []string) (map[string]float64, error) {
	values := make(map[string]float64, len(paths))
	roots := make(map[string]any)
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		endpoint, key, _ := strings.Cut(path, ".")
		if endpoint == "earnings" && strings.EqualFold(instrument, "ETF") {
			continue
		}
		root, found := roots[endpoint]
		if !found {
			ttl := 18 * time.Hour
			if endpoint == "earnings" {
				ttl = time.Hour
			}
			data, err := history.API.Get(ctx, endpoint, url.Values{"symbol": {symbol}}, ttl)
			if err != nil && !errors.Is(err, gateway.ErrNotFound) {
				return nil, fmt.Errorf("%s %s: %w", symbol, endpoint, err)
			}
			if err == nil && json.Unmarshal(data, &root) != nil {
				return nil, fmt.Errorf("%s %s: invalid fundamentals response", symbol, endpoint)
			}
			roots[endpoint] = root
		}
		if value, ok := field(root, key); ok {
			values[path] = value
		}
	}
	return values, nil
}

type series struct {
	Meta struct {
		Zone string `json:"exchange_timezone"`
		MIC  string `json:"mic_code"`
		Type string `json:"type"`
	} `json:"meta"`
	Values []map[string]any `json:"values"`
}

func (history History) series(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) (series, error) {
	data, err := history.API.Get(ctx, endpoint, params, ttl)
	if err != nil {
		return series{}, fmt.Errorf("%s %s: %w", params.Get("symbol"), endpoint, err)
	}
	if err := ctx.Err(); err != nil {
		return series{}, err
	}
	var result series
	if json.Unmarshal(data, &result) != nil || result.Values == nil {
		return series{}, fmt.Errorf("%s %s: expected a values array", params.Get("symbol"), endpoint)
	}
	return result, nil
}

func outputSize(required int) string {
	for _, size := range []int{64, 256, 512, 1024, 2048} {
		if required <= size {
			return strconv.Itoa(size)
		}
	}
	return "5000"
}

func rowDate(row map[string]any) string {
	date, _ := row["datetime"].(string)
	if len(date) < 10 {
		return ""
	}
	return date[:10]
}

func publicationEvidenceSince(now time.Time, instrument string) string {
	day := now.AddDate(0, 0, -2)
	if strings.EqualFold(instrument, "Physical Currency") || strings.EqualFold(instrument, "Forex") {
		for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			day = day.AddDate(0, 0, -1)
		}
	}
	return day.Format(time.DateOnly)
}

func (history History) prices(ctx context.Context, symbol, size string, now time.Time, target *string) ([]engine.Day, string, error) {
	params := url.Values{"symbol": {symbol}, "interval": {"1day"}, "outputsize": {size}}
	end := now.Format(time.DateOnly)
	continuous := strings.Contains(symbol, "/")
	if continuous {
		end = now.AddDate(0, 0, -1).Format(time.DateOnly)
	}
	params.Set("end_date", end)
	ttl := 30 * time.Minute
	if continuous {
		ttl = 23 * time.Hour
	}
	rows, err := history.series(ctx, "time_series", params, ttl)
	if err != nil {
		return nil, "", err
	}
	confirmed := false
	if !continuous {
		end, confirmed = history.lastClosed(ctx, now, rows)
		if confirmed {
			params.Set("end_date", end+"T23:59:59")
			rows, err = history.series(ctx, "time_series", params, 23*time.Hour)
			if err != nil {
				return nil, "", err
			}
		}
	}
	seen := make(map[string]bool, len(rows.Values))
	prices := make([]engine.Day, 0, len(rows.Values))
	for _, row := range rows.Values {
		date := rowDate(row)
		if date == "" || date > end || seen[date] {
			continue
		}
		if _, err := time.Parse(time.DateOnly, date); err != nil {
			return nil, "", fmt.Errorf("%s: invalid daily candle date", symbol)
		}
		price, ok := number(row["close"])
		if !ok || price <= 0 || price > 1e100 {
			return nil, "", fmt.Errorf("%s: invalid close for %s", symbol, date)
		}
		seen[date] = true
		prices = append(prices, engine.Day{Date: date, Frame: rule.Frame{Price: price, Valid: true}})
	}
	slices.SortFunc(prices, func(left, right engine.Day) int { return cmp.Compare(left.Date, right.Date) })
	if len(prices) == 0 {
		return nil, "", fmt.Errorf("%s: no closed daily candles", symbol)
	}
	if target != nil && (confirmed || seen[end] || continuous && prices[len(prices)-1].Date >= publicationEvidenceSince(now, rows.Meta.Type)) {
		*target = end
	}
	return prices, rows.Meta.Type, nil
}

func (history History) lastClosed(ctx context.Context, now time.Time, rows series) (string, bool) {
	local := now
	if zone, err := time.LoadLocation(rows.Meta.Zone); err == nil {
		local = now.In(zone)
	}
	today := local.Format(time.DateOnly)
	prior := local.AddDate(0, 0, -1).Format(time.DateOnly)
	if rows.Meta.MIC == "" || rows.Meta.Zone == "" || !slices.ContainsFunc(rows.Values, func(row map[string]any) bool { return rowDate(row) == today }) {
		return prior, false
	}
	data, err := history.API.Get(ctx, "exchange_schedule", url.Values{"mic_code": {rows.Meta.MIC}, "date": {today}}, 23*time.Hour)
	var schedule struct {
		Data []struct {
			Code     string `json:"code"`
			Sessions []struct {
				Type  string `json:"session_type"`
				Close string `json:"close_time"`
			} `json:"sessions"`
		} `json:"data"`
	}
	last := ""
	if err == nil && json.Unmarshal(data, &schedule) == nil {
		for _, exchange := range schedule.Data {
			if exchange.Code != rows.Meta.MIC {
				continue
			}
			for _, session := range exchange.Sessions {
				switch strings.ToLower(session.Type) {
				case "pre", "post", "after", "extended", "pre_market", "post_market":
					continue
				}
				if _, err := time.Parse(time.TimeOnly, session.Close); err == nil {
					last = max(last, session.Close)
				}
			}
		}
	}
	if last == "" && rows.Meta.Zone == "America/New_York" {
		last = "16:00:00"
	}
	if last != "" && local.Format(time.TimeOnly) >= last {
		return today, true
	}
	return prior, false
}

func (history History) Daily(ctx context.Context, plan *rule.Plan, symbol string, days int) ([]engine.Day, error) {
	return history.daily(ctx, plan, symbol, days, nil, nil)
}

func (history History) ScheduledDaily(ctx context.Context, plan *rule.Plan, symbol string, days int) ([]engine.Day, string, error) {
	var target string
	prices, err := history.daily(ctx, plan, symbol, days, nil, &target)
	return prices, target, err
}

func (history History) daily(ctx context.Context, plan *rule.Plan, symbol string, days int, run *backtestRun, target *string) ([]engine.Day, error) {
	if rule.IsEval(symbol) {
		return nil, errors.New("EVAL: symbols have no daily source")
	}
	size := outputSize(days + 2)
	prices, instrument, err := history.prices(ctx, symbol, size, history.now(), target)
	if err != nil {
		return nil, err
	}
	prices = prices[max(0, len(prices)-days-1):]
	if run != nil {
		if err := run.reserve(plan, len(prices)); err != nil {
			return nil, err
		}
	}
	if len(plan.Fields) == 0 && len(plan.Indicators) == 0 {
		return prices, nil
	}
	fields, err := history.fundamentals(ctx, symbol, instrument, plan.Fields)
	if err != nil {
		return nil, err
	}
	if run != nil && len(plan.Indicators) == 0 {
		for index := range prices {
			prices[index].Frame.Values = fields
		}
		return prices, nil
	}
	rows := make(map[string]map[string]float64, len(prices))
	for pos, day := range prices {
		values := make(map[string]float64, len(fields)+len(plan.Indicators))
		for key, value := range fields {
			values[key] = value
		}
		prices[pos].Frame.Values = values
		rows[day.Date] = values
	}
	for _, spec := range plan.Indicators {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		params := url.Values{"symbol": {symbol}, "interval": {"1day"}, "outputsize": {size}, "end_date": {prices[len(prices)-1].Date}}
		for key, value := range spec.Params {
			params.Set(key, value)
		}
		points, err := history.series(ctx, spec.Name, params, 23*time.Hour)
		if errors.Is(err, gateway.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, point := range points.Values {
			values := rows[rowDate(point)]
			if values == nil {
				continue
			}
			if value, ok := number(point[spec.Output]); ok {
				values[spec.Key] = value
			}
		}
	}
	return prices, nil
}

const (
	maxBacktestRows   = 1 << 20
	maxBacktestChecks = 8 << 20
	maxSymbolInputs   = 128 << 10
	maxBatchChecks    = 32 << 10
	maxBacktestHits   = 32 << 10
	maxBacktestBytes  = 32 << 20
)

var backtestSlots = make(chan struct{}, 2)

type backtestRun struct {
	mu              sync.Mutex
	rows, checks    int
	hitBytes, bytes int
	hits            []engine.Hit
}

func (run *backtestRun) reserve(plan *rule.Plan, rows int) error {
	if rows*(len(plan.Fields)+len(plan.Indicators)) > maxSymbolInputs {
		return fmt.Errorf("%w: backtest exceeds %d daily inputs per symbol; reduce days, fields or indicators", engine.ErrInvalid, maxSymbolInputs)
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	run.rows += rows
	run.checks += rows * plan.Size()
	if run.rows > maxBacktestRows || run.checks > maxBacktestChecks {
		return fmt.Errorf("%w: backtest exceeds %d candles or %d condition checks; reduce days, symbols or condition complexity", engine.ErrInvalid, maxBacktestRows, maxBacktestChecks)
	}
	return nil
}

func maxHitBytes(plan *rule.Plan) (int, error) {
	const numberPadding = 24
	values := plan.Explain(rule.Frame{}, rule.Frame{})
	encoded, err := json.Marshal(engine.Hit{Date: time.DateOnly, Values: values})
	return len(encoded) + 1 + numberPadding*(1+len(values.Current)+len(values.Previous)), err
}

func (run *backtestRun) collect(plan *rule.Plan, matches []engine.Hit) error {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.hitBytes == 0 {
		size, err := maxHitBytes(plan)
		if err != nil {
			return err
		}
		run.hitBytes = size
		run.bytes = len(`{"alerts":[]}`)
	}
	size := run.hitBytes + len(matches[0].Symbol)
	if len(run.hits)+len(matches) > maxBacktestHits || len(matches) > (maxBacktestBytes-run.bytes)/size {
		return fmt.Errorf("%w: backtest exceeds %d alerts or a %d MiB response budget; reduce days, symbols or condition complexity", engine.ErrInvalid, maxBacktestHits, maxBacktestBytes>>20)
	}
	run.bytes += len(matches) * size
	run.hits = append(run.hits, matches...)
	return nil
}

func (run *backtestRun) evaluate(ctx context.Context, plan *rule.Plan, symbol string, prices []engine.Day, days int) error {
	first := max(0, len(prices)-days)
	batch := max(1, maxBatchChecks/max(1, plan.Size()))
	for start := first; start < len(prices); start += batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+batch, len(prices))
		withPreviousMatch := max(first, start-1)
		matches := engine.Backtest(plan, symbol, prices[:end], end-withPreviousMatch)
		if len(matches) > 0 && matches[0].Date < prices[start].Date {
			matches = matches[1:]
		}
		if len(matches) > 0 {
			if err := run.collect(plan, matches); err != nil {
				return err
			}
		}
	}
	return nil
}

func (history History) Backtest(ctx context.Context, plan *rule.Plan, days int) ([]engine.Hit, error) {
	select {
	case backtestSlots <- struct{}{}:
		defer func() { <-backtestSlots }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var workers sync.WaitGroup
	run := backtestRun{hits: make([]engine.Hit, 0)}
	symbols := plan.Rule.Symbols
	for range min(len(symbols), 4) {
		workers.Go(func() {
			for {
				run.mu.Lock()
				if len(symbols) == 0 || ctx.Err() != nil {
					run.mu.Unlock()
					return
				}
				symbol := symbols[0]
				symbols = symbols[1:]
				run.mu.Unlock()
				prices, err := history.daily(ctx, plan, symbol, days, &run, nil)
				if err != nil {
					cancel(err)
					return
				}
				if err := run.evaluate(ctx, plan, symbol, prices, days); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	workers.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	engine.SortHits(run.hits)
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return run.hits, nil
}
