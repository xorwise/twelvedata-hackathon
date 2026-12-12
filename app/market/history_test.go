package market_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type query map[string]string

type request struct {
	endpoint string
	params   query
	ttl      time.Duration
	body     string
	err      error
}

type fakeAPI struct {
	test    *testing.T
	mu      sync.Mutex
	pending []request
}

func (api *fakeAPI) Get(_ context.Context, endpoint string, params url.Values, ttl time.Duration) ([]byte, error) {
	api.mu.Lock()
	defer api.mu.Unlock()
next:
	for index, want := range api.pending {
		if want.endpoint != endpoint || (want.ttl != 0 && ttl != want.ttl) {
			continue
		}
		for key, value := range want.params {
			if params.Get(key) != value {
				continue next
			}
		}
		api.pending = slices.Delete(api.pending, index, index+1)
		return []byte(want.body), want.err
	}
	api.test.Errorf("unexpected %s?%s (ttl %s)", endpoint, params.Encode(), ttl)
	return nil, errors.New("unexpected market request")
}

func instant(test *testing.T, raw string) time.Time {
	test.Helper()
	stamp, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		test.Fatal(err)
	}
	return stamp
}

func historyAt(test *testing.T, now string, requests ...request) market.History {
	test.Helper()
	clock := instant(test, now)
	api := &fakeAPI{test: test, pending: slices.Clone(requests)}
	test.Cleanup(func() {
		for _, missing := range api.pending {
			test.Errorf("missing %s %v (ttl %s)", missing.endpoint, missing.params, missing.ttl)
		}
	})
	return market.History{API: api, Now: func() time.Time { return clock }}
}

func dailyPlan(test *testing.T, condition string, symbols ...string) *rule.Plan {
	test.Helper()
	plan, err := rule.Compile(rule.Rule{Name: "test", Mode: "daily", Symbols: symbols, Condition: []byte(condition)})
	if err != nil {
		test.Fatal(err)
	}
	return plan
}

func TestBacktestMondayCrossUsesFridayAndAlignedIndicator(test *testing.T) {
	plan := dailyPlan(test, `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`, "AAPL")
	history := historyAt(test, "2026-12-15T15:15:00Z",
		request{endpoint: "time_series", params: query{"symbol": "AAPL", "interval": "1day", "end_date": "2026-12-15"}, body: `{
			"meta":{"mic_code":"XNAS","exchange_timezone":"America/New_York"},
			"values":[{"datetime":"2026-12-11","close":"10"},{"datetime":"2026-12-10","close":90},
			          {"datetime":"2026-12-14 00:00:00","close":12},{"datetime":"2026-12-14","close":1}]}`},
		request{endpoint: "sma", params: query{"symbol": "AAPL", "interval": "1day", "end_date": "2026-12-14", "time_period": "20", "series_type": "close"}, body: `{
			"values":[{"datetime":"2026-12-15","sma":99},{"datetime":"2026-12-14","sma":"11"},
			          {"datetime":"2026-12-13","sma":2},{"datetime":"2026-12-11","sma":10}]}`},
	)
	hits, err := history.Backtest(test.Context(), plan, 1)
	if err != nil || len(hits) != 1 || hits[0].Symbol != "AAPL" || hits[0].Date != "2026-12-14" {
		test.Fatalf("expected Monday crossing, got %+v, %v", hits, err)
	}
	key := plan.Indicators[0].Key
	values := hits[0].Values
	if values.Previous["price"] != 10.0 || values.Previous[key] != 10.0 || values.Price != 12 || values.Current[key] != 11.0 {
		test.Fatalf("misaligned prices or averages: %+v", values)
	}
}

func TestDailyContinuousUsesClosedUTCDays(test *testing.T) {
	for _, symbol := range []string{"BTC/USD", "EUR/USD"} {
		test.Run(symbol, func(test *testing.T) {
			history := historyAt(test, "2026-12-14T06:59:59+07:00", request{
				endpoint: "time_series", ttl: 23 * time.Hour,
				params: query{"symbol": symbol, "interval": "1day", "end_date": "2026-12-12", "outputsize": "64"},
				body: `{"values":[{"datetime":"2026-12-13","close":null},{"datetime":"2026-12-12","close":"12.5"},
				                  {"datetime":"2026-12-10","close":10},{"datetime":"2026-12-11","close":11}]}`,
			})
			days, err := history.Daily(test.Context(), &rule.Plan{}, symbol, 1)
			if err != nil || len(days) != 2 || days[0].Date != "2026-12-11" || days[1].Date != "2026-12-12" || !days[1].Frame.Valid || days[1].Frame.Price != 12.5 {
				test.Fatalf("expected Friday prehistory and closed Saturday, got %+v, %v", days, err)
			}
		})
	}
}

func TestDailySparseIndicatorUsesRequestedOutput(test *testing.T) {
	plan := dailyPlan(test, `{"left":{"indicator":{"name":"macd","interval":"1day","output":"macd_signal"}},"op":"gt","right":{"value":0}}`, "BTC/USD")
	history := historyAt(test, "2026-12-13T10:00:00Z",
		request{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-12","close":12},
			{"datetime":"2026-12-11","close":11},{"datetime":"2026-12-10","close":10}]}`},
		request{endpoint: "macd", params: query{"end_date": "2026-12-12", "signal_period": "9"}, body: `{"values":[
			{"datetime":"2026-12-10","macd":"99","macd_signal":"-0.25"},
			{"datetime":"2026-12-12","macd":"99","macd_signal":null},{"macd_signal":77}]}`},
	)
	days, err := history.Daily(test.Context(), plan, "BTC/USD", 2)
	if err != nil || len(days) != 3 || days[0].Frame.Values[plan.Indicators[0].Key] != -0.25 || len(days[1].Frame.Values) != 0 || len(days[2].Frame.Values) != 0 {
		test.Fatalf("expected the signal only on its own date, got %+v, %v", days, err)
	}
}

func TestDailyExchangeClose(test *testing.T) {
	const early = `{"data":[{"code":"OTHER","sessions":[{"close_time":"22:00:00"}]},
		{"code":"XNYS","sessions":[{"session_type":"pre","close_time":"09:30:00"},
		{"session_type":"regular","close_time":"13:00:00"},{"session_type":"POST","close_time":"20:00:00"}]}]}`
	const split = `{"data":[{"code":"XTKS","sessions":[{"close_time":"15:30:00"},{"close_time":"11:30:00"}]}]}`
	for _, check := range []struct {
		name, now, zone, mic, today, previous string
		schedule                              string
		closed                                bool
	}{
		{"before early close", "2026-11-27T17:59:59Z", "America/New_York", "XNYS", "2026-11-27", "2026-11-25", early, false},
		{"at early close", "2026-11-27T18:00:00Z", "America/New_York", "XNYS", "2026-11-27", "2026-11-25", early, true},
		{"after UTC midnight", "2026-11-28T00:15:00Z", "America/New_York", "XNYS", "2026-11-27", "2026-11-25", early, true},
		{"US fallback in daylight time", "2026-07-14T20:00:00Z", "America/New_York", "XNYS", "2026-07-14", "2026-07-13", "", true},
		{"between sessions", "2026-07-14T04:30:00Z", "Asia/Tokyo", "XTKS", "2026-07-14", "2026-07-13", split, false},
		{"after last session", "2026-07-14T06:31:00Z", "Asia/Tokyo", "XTKS", "2026-07-14", "2026-07-13", split, true},
		{"unusable schedule", "2026-07-14T11:00:00Z", "Asia/Tokyo", "XTKS", "2026-07-14", "2026-07-13", `{`, false},
	} {
		test.Run(check.name, func(test *testing.T) {
			probe := request{endpoint: "time_series", ttl: 30 * time.Minute,
				params: query{"symbol": "TEST", "end_date": check.now[:10], "outputsize": "256"},
				body: fmt.Sprintf(`{"meta":{"mic_code":%q,"exchange_timezone":%q},"values":[{"datetime":%q,"close":9},{"datetime":%q,"close":8}]}`,
					check.mic, check.zone, check.today, check.previous)}
			schedule := request{endpoint: "exchange_schedule", params: query{"mic_code": check.mic, "date": check.today}, body: check.schedule}
			if check.schedule == "" {
				schedule.err = gateway.ErrNotFound
			}
			calls := []request{probe, schedule}
			wantDate, wantPrice := check.previous, 8.0
			if check.closed {
				calls = append(calls, request{endpoint: "time_series", ttl: 23 * time.Hour,
					params: query{"symbol": "TEST", "end_date": check.today + "T23:59:59"},
					body:   fmt.Sprintf(`{"values":[{"datetime":%q,"close":10}]}`, check.today)})
				wantDate, wantPrice = check.today, 10
			}
			days, err := historyAt(test, check.now, calls...).Daily(test.Context(), &rule.Plan{}, "TEST", 63)
			if err != nil || len(days) != 1 || days[0].Date != wantDate || days[0].Frame.Price != wantPrice {
				test.Fatalf("expected %s close %g, got %+v, %v", wantDate, wantPrice, days, err)
			}
		})
	}
}

func TestBacktestSortsAcrossSymbols(test *testing.T) {
	var calls []request
	symbols := []string{"Z", "Y", "X", "W", "V", "U", "T", "S", "R"}
	for _, symbol := range symbols {
		calls = append(calls, request{endpoint: "time_series", params: query{"symbol": symbol, "outputsize": "5000"},
			body: `{"values":[{"datetime":"2026-12-11","close":11},{"datetime":"2026-12-10","close":10},{"datetime":"2026-12-09","close":11}]}`})
	}
	plan := dailyPlan(test, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, symbols...)
	hits, err := historyAt(test, "2026-12-12T00:00:00Z", calls...).Backtest(test.Context(), plan, 4998)
	if err != nil || len(hits) != 2*len(symbols) {
		test.Fatalf("got %d hits, %v", len(hits), err)
	}
	for index, hit := range hits {
		date := []string{"2026-12-09", "2026-12-11"}[index/len(symbols)]
		if hit.Date != date || hit.Symbol != symbols[len(symbols)-1-index%len(symbols)] {
			test.Fatalf("out-of-order hit at %d: %+v", index, hit)
		}
	}
}

func TestDailyResolvesFieldsOncePerEndpoint(test *testing.T) {
	plan := &rule.Plan{Fields: []string{
		"earnings.earnings.0.surprise_prc", "earnings.earnings.1.surprise_prc", "earnings.earnings.2.surprise_prc",
		"earnings.earnings.-1.surprise_prc", "earnings.earnings.bad", "earnings.earnings.3", "earnings.missing",
		"statistics.metrics.pe", "statistics.metrics.none", "statistics.metrics.flag", "statistics.metrics.bad",
		"statistics.metrics.nan", "statistics.metrics.inf", "statistics.metrics.pe.child", "statistics.metrics",
		"income_statement.income_statement.1.sales", "balance_sheet.assets", "balance_sheet.liabilities",
	}}
	symbol := query{"symbol": "AAPL"}
	history := historyAt(test, "2026-12-12T10:00:00Z",
		request{endpoint: "time_series", params: symbol, body: `{"values":[{"datetime":"2026-12-11","close":11},{"datetime":"2026-12-10","close":10}]}`},
		request{endpoint: "earnings", params: symbol, ttl: time.Hour, body: `{"earnings":[{"surprise_prc":" -3.25 "},{"surprise_prc":0},{"surprise_prc":null}]}`},
		request{endpoint: "statistics", params: symbol, ttl: 18 * time.Hour, body: `{"metrics":{"pe":-2,"none":null,"flag":true,"bad":"n/a","nan":"NaN","inf":"+Inf"}}`},
		request{endpoint: "income_statement", params: symbol, body: `{"income_statement":[{"sales":700},{"sales":"1.23e2"}]}`},
		request{endpoint: "balance_sheet", params: symbol, err: gateway.ErrNotFound},
	)
	days, err := history.Daily(test.Context(), plan, "AAPL", 30)
	if err != nil || len(days) != 2 {
		test.Fatalf("expected two days with fundamentals, got %+v, %v", days, err)
	}
	want := map[string]float64{
		"earnings.earnings.0.surprise_prc": -3.25, "earnings.earnings.1.surprise_prc": 0,
		"statistics.metrics.pe": -2, "income_statement.income_statement.1.sales": 123,
	}
	for _, day := range days {
		if !maps.Equal(day.Frame.Values, want) {
			test.Errorf("%s fields: got %v, want %v", day.Date, day.Frame.Values, want)
		}
	}
}

func TestDailySkipsETFEarningsAndMissingIndicator(test *testing.T) {
	plan := dailyPlan(test, `{"any":[
		{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lte","right":{"value":0}},
		{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lte","right":{"value":0}}]}`, "SPY")
	history := historyAt(test, "2026-12-12T10:00:00Z",
		request{endpoint: "time_series", body: `{"meta":{"type":"EtF"},"values":[{"datetime":"2026-12-11","close":11}]}`},
		request{endpoint: "rsi", params: query{"symbol": "SPY"}, err: gateway.ErrNotFound},
	)
	hits, err := history.Backtest(test.Context(), plan, 30)
	if err != nil || len(hits) != 0 {
		test.Fatalf("absent operands must not compare as zero: %+v, %v", hits, err)
	}
}

func TestBacktestPropagatesDailyFailures(test *testing.T) {
	plan := dailyPlan(test, `{"left":{"field":"statistics.pe"},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day"}}}`, "TEST")
	prices := request{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-11","close":11}]}`}
	stats := request{endpoint: "statistics", body: `{"pe":12}`}
	failure := errors.New("upstream failure")
	for _, check := range []struct {
		name, reason string
		calls        []request
	}{
		{"prices unavailable", "", []request{{endpoint: "time_series", err: failure}}},
		{"final close unavailable", "", []request{
			{endpoint: "time_series", body: `{"meta":{"mic_code":"XTKS","exchange_timezone":"Asia/Tokyo"},"values":[{"datetime":"2026-12-14","close":1}]}`},
			{endpoint: "exchange_schedule", body: `{"data":[{"code":"XTKS","sessions":[{"close_time":"15:30:00"}]}]}`},
			{endpoint: "time_series", params: query{"end_date": "2026-12-14T23:59:59"}, err: failure},
		}},
		{"invalid envelope", "values array", []request{{endpoint: "time_series", body: `{"values":null}`}}},
		{"only open day", "no closed", []request{{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-14","close":1}]}`}}},
		{"bad date", "invalid daily", []request{{endpoint: "time_series", body: `{"values":[{"datetime":"2026-02-31","close":1}]}`}}},
		{"bad close", "invalid close", []request{{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-11","close":"NaN"}]}`}}},
		{"zero close", "invalid close", []request{{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-11","close":0}]}`}}},
		{"oversized close", "invalid close", []request{{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-11","close":"1e101"}]}`}}},
		{"bad fundamentals", "invalid fundamentals", []request{prices, {endpoint: "statistics", body: `{`}}},
		{"fundamentals unavailable", "", []request{prices, {endpoint: "statistics", err: failure}}},
		{"bad indicator", "values array", []request{prices, stats, {endpoint: "sma", body: `{}`}}},
		{"indicator unavailable", "", []request{prices, stats, {endpoint: "sma", err: failure}}},
	} {
		test.Run(check.name, func(test *testing.T) {
			hits, err := historyAt(test, "2026-12-14T10:00:00Z", check.calls...).Backtest(test.Context(), plan, 30)
			if hits != nil || err == nil || !strings.Contains(err.Error(), "TEST") || !strings.Contains(err.Error(), check.reason) || (check.reason == "" && !errors.Is(err, failure)) {
				test.Fatalf("expected symbol-scoped failure without results, got %+v, %v", hits, err)
			}
		})
	}
}

func TestHistoryRejectsSyntheticSymbolsBeforeRequests(test *testing.T) {
	const symbol = "EVAL:BTC/USD"
	plan, err := rule.Compile(rule.Rule{Name: "test", Symbols: []string{symbol}, Condition: []byte(`{"left":{"price":{}},"op":"gt","right":{"value":10}}`)})
	if err != nil {
		test.Fatal(err)
	}
	history := historyAt(test, "2026-12-12T10:00:00Z")
	_, daily := history.Daily(test.Context(), plan, symbol, 30)
	_, backtest := history.Backtest(test.Context(), plan, 30)
	_, warmup := history.Warmup(test.Context(), symbol, "1min", 20)
	_, news := history.Releases(test.Context(), symbol, history.Now())
	for method, err := range map[string]error{"Daily": daily, "Backtest": backtest, "Warmup": warmup, "Releases": news} {
		if err == nil || !strings.Contains(err.Error(), "EVAL:") {
			test.Errorf("%s: expected EVAL rejection, got %v", method, err)
		}
	}
}
