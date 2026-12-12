package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

var testMinute = time.Now().UTC().Truncate(time.Minute).Add(time.Minute)

func openDB(test *testing.T, path string) *sql.DB {
	test.Helper()
	database, err := sql.Open("sqlite", path)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { _ = database.Close() })
	database.SetMaxOpenConns(1)
	if _, err := database.Exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=2000`); err != nil {
		test.Fatal(err)
	}
	return database
}

func testClient(test *testing.T, database *sql.DB, base string, limit int) *Client {
	test.Helper()
	client, err := New(database, base, "", limit)
	if err != nil {
		test.Fatal(err)
	}
	client.now = func() time.Time { return testMinute }
	test.Cleanup(client.http.CloseIdleConnections)
	return client
}

func TestCacheAndBudgetSurviveRestart(test *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.Path != "/v1/time_series" || req.URL.RawQuery != "interval=1day&option=first&option=second&symbol=BTC%2FUSD" {
			test.Error("unexpected target")
		}
		if req.Header.Get("Authorization") != "apikey dummy-test-key" || req.Header.Get("Accept") != "application/json" {
			test.Error("missing authentication or accept header")
		}
		_, _ = fmt.Fprintf(writer, `{"call":%d}`, calls.Add(1))
	}))
	defer server.Close()
	path := filepath.Join(test.TempDir(), "market.db")
	makeClient := func(database *sql.DB) *Client {
		client, err := New(database, server.URL+"/v1/", "dummy-test-key", 1000)
		if err != nil {
			test.Fatal(err)
		}
		client.now = func() time.Time { return testMinute }
		test.Cleanup(client.http.CloseIdleConnections)
		return client
	}
	database := openDB(test, path)
	first := makeClient(database)
	params := url.Values{"interval": {"1day"}, "symbol": {" btc/usd "}, "option": {"second", "first"}}
	body, err := first.Get(test.Context(), "time_series", params, time.Hour)
	if err != nil || string(body) != `{"call":1}` || params.Get("option") != "second" || params.Get("symbol") != " btc/usd " {
		test.Fatalf("unexpected first read or modified arguments: %v", err)
	}
	body[0] = '!'
	if err := database.Close(); err != nil {
		test.Fatal(err)
	}
	second := makeClient(openDB(test, path))
	var elapsed atomic.Int64
	second.now = func() time.Time { return testMinute.Add(time.Duration(elapsed.Load())) }
	params = url.Values{"OPTION": {"first", "second"}, "symbol": {"BTC/USD"}, "interval": {"1day"}}
	check := func(ttl time.Duration, expected int) {
		test.Helper()
		body, err := second.Get(test.Context(), "TIME_SERIES", params, ttl)
		if err != nil || string(body) != fmt.Sprintf(`{"call":%d}`, expected) {
			test.Fatalf("expected call %d, received %s, %v", expected, body, err)
		}
	}
	check(time.Hour, 1)
	if stats := second.Stats(); stats.Used != 1 || stats.Limit != 610 || stats.CacheHits != 1 || stats.Requests != 0 {
		test.Fatalf("wrong restarted metrics: %+v", stats)
	}
	check(0, 2)
	check(time.Hour, 1)
	elapsed.Store(int64(20 * time.Second))
	check(10*time.Second, 3)
	check(time.Hour, 3)
	elapsed.Store(int64(31 * time.Second))
	check(time.Hour, 4)
	raw, err := json.Marshal(second.Stats())
	var stats map[string]any
	if err != nil || json.Unmarshal(raw, &stats) != nil || stats["limit"] != 610.0 || stats["requests"] != 3.0 || stats["used"] != 4.0 || stats["cache_hits"] != 3.0 {
		test.Fatalf("wrong metrics: %s", raw)
	}
}

func TestCacheRetriesIncompleteSeries(test *testing.T) {
	const partial = `{"values":[{"datetime":"2026-12-13","close":13},{"datetime":"2026-12-11","close":11}]}`
	const complete = `{"values":[{"datetime":"2026-12-11","close":11},{"datetime":"2026-12-12 00:00:00","close":12}]}`
	for _, check := range []struct {
		name, endpoint, symbol, interval, end, first, final string
		legacy                                              bool
	}{
		{"continuous weekend", "time_series", "BTC/USD", "1day", "2026-12-12", partial, complete, false},
		{"forex Saturday", "time_series", "EUR/USD", "1day", "2026-12-12", `{"meta":{"type":"Forex"},"values":[{"datetime":"2026-12-11","close":1.1}]}`, complete, false},
		{"currency Sunday", "time_series", "EUR/USD", "1day", "2026-12-13", `{"meta":{"type":"Physical Currency"},"values":[{"datetime":"2026-12-11","close":1.1}]}`, partial, true},
		{"legacy cache", "time_series", "BTC/USD", "1day", "2026-12-12", partial, complete, true},
		{"confirmed exchange close", "time_series", "AAPL", "1day", "2026-12-11T23:59:59", `{"values":[]}`, partial, false},
		{"indicator", "sma", "AAPL", "1day", "2026-12-11", `{"values":[{"datetime":"2026-12-10","sma":10}]}`, `{"values":[{"datetime":"2026-12-11","sma":11}]}`, false},
		{"null daily output", "sma", "BTC/USD", "1day", "2026-12-12", `{"values":[{"datetime":"2026-12-12","sma":null}]}`, `{"values":[{"datetime":"2026-12-12","sma":" 0 "}]}`, true},
		{"omitted stochrsi d", "stochrsi", "BTC/USD", "1day", "2026-12-12", `{"values":[{"datetime":"2026-12-12","k":15},{"datetime":"2026-12-11","k":9,"d":9}]}`, `{"values":[{"datetime":"2026-12-12","k":15,"d":11}]}`, true},
		{"null hourly close", "time_series", "BTC/USD", "1h", "2026-12-12T23:59:59", `{"values":[{"datetime":"2026-12-12 00:00:00","close":null}]}`, `{"values":[{"datetime":"2026-12-12 00:00:00","close":" 12.5 ","volume":null}]}`, true},
	} {
		test.Run(check.name, func(test *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					_, _ = io.WriteString(writer, check.first)
				} else {
					_, _ = io.WriteString(writer, check.final)
				}
			}))
			defer server.Close()
			database := openDB(test, ":memory:")
			client := testClient(test, database, server.URL, 610)
			var elapsed atomic.Int64
			client.now = func() time.Time { return testMinute.Add(time.Duration(elapsed.Load())) }
			params := url.Values{"interval": {check.interval}, "symbol": {check.symbol}, "end_date": {check.end}}
			ttl, lastRead := 23*time.Hour, 22*time.Hour
			if check.interval == "1h" {
				ttl, lastRead = time.Hour, 45*time.Minute
			}
			read := func(after time.Duration, want string) {
				test.Helper()
				elapsed.Store(int64(after))
				body, err := client.Get(test.Context(), check.endpoint, params, ttl)
				if err != nil || string(body) != want {
					test.Fatalf("at %s: got %s, %v; want %s", after, body, err, want)
				}
			}
			read(0, check.first)
			var lifetime time.Duration
			if err := database.QueryRow(`SELECT expires - fetched FROM gateway_cache`).Scan(&lifetime); err != nil || lifetime != time.Minute {
				test.Fatalf("expected a one-minute partial entry, got %s, %v", lifetime, err)
			}
			if check.legacy {
				if _, err := database.Exec(`UPDATE gateway_cache SET expires = fetched + ?`, ttl); err != nil {
					test.Fatal(err)
				}
			}
			read(59*time.Second, check.first)
			read(time.Minute, check.final)
			read(lastRead, check.final)
			if calls.Load() != 2 || client.Stats().CacheHits != 2 {
				test.Fatalf("expected one retry and two cache hits, got %+v", client.Stats())
			}
		})
	}
}

func TestCacheRepairsDelayedWarmupSlot(test *testing.T) {
	boundary := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	for _, check := range []struct {
		interval      string
		width, offset time.Duration
	}{
		{"1min", time.Minute, 5 * time.Second},
		{"5min", 5 * time.Minute, 25 * time.Second},
		{"1h", time.Hour, 65 * time.Second},
	} {
		test.Run(check.interval, func(test *testing.T) {
			first := fmt.Sprintf(`{"values":[{"datetime":"2026-12-13T00:00:00Z","close":99},{"datetime":%q,"close":10}]}`, boundary.Add(-2*check.width).Format(time.DateTime))
			complete := fmt.Sprintf(`{"values":[{"datetime":%q,"close":30}]}`, boundary.Add(-check.width).Format(time.RFC3339))
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					_, _ = io.WriteString(writer, first)
				} else {
					_, _ = io.WriteString(writer, complete)
				}
			}))
			defer server.Close()
			client := testClient(test, openDB(test, ":memory:"), server.URL, 610)
			var elapsed atomic.Int64
			client.now = func() time.Time { return boundary.Add(time.Duration(elapsed.Load())) }
			params := url.Values{"interval": {check.interval}, "symbol": {"BTC/USD"}, "timezone": {"UTC"}, "end_date": {"2026-12-12T23:59:59"}}
			for _, want := range []string{first, complete, complete} {
				body, err := client.Get(test.Context(), "time_series", params, check.width)
				if err != nil || string(body) != want {
					test.Fatalf("got %s, %v; want %s", body, err, want)
				}
				elapsed.Store(int64(check.offset))
			}
			if calls.Load() != 2 || client.Stats().CacheHits != 1 {
				test.Fatalf("expected one repair and a cached complete series, got %+v", client.Stats())
			}
		})
	}
}

func TestSeriesCacheChecksUsableValues(test *testing.T) {
	for _, check := range []struct {
		name, endpoint, interval, rows string
		partial                        bool
	}{
		{"older invalid warmup close", "time_series", "5min", `{"datetime":"2026-12-11 20:00:00","close":10},{"datetime":"2026-12-11 19:55:00","close":false}`, true},
		{"open candle ignored", "time_series", "1h", `{"datetime":"2026-12-12T00:00:00Z","close":null},{"datetime":"2026-12-11T22:00:00","close":"12"}`, false},
		{"missing close", "time_series", "1day", `{"datetime":"2026-12-11","open":123}`, true},
		{"nonpositive close", "time_series", "1day", `{"datetime":"2026-12-11","close":0}`, true},
		{"oversized close", "time_series", "1day", `{"datetime":"2026-12-11","close":"1e101"}`, true},
		{"missing output", "sma", "1day", `{"datetime":"2026-12-11","close":123}`, true},
		{"nonfinite output", "sma", "1day", `{"datetime":"2026-12-11","sma":"NaN"}`, true},
		{"partial multiple outputs", "macd", "1day", `{"datetime":"2026-12-11","macd":"99","macd_signal":null,"macd_hist":1}`, true},
		{"missing band", "bbands", "1day", `{"datetime":"2026-12-11","upper_band":12,"lower_band":8}`, true},
		{"other indicator", "stochrsi", "1day", `{"datetime":"2026-12-11","k":1,"d":"+Inf"}`, true},
		{"sparse history", "macd", "1day", `{"datetime":"2026-12-10","macd":null},{"datetime":"2026-12-11","macd":-1,"macd_signal":"-1","macd_hist":0}`, false},
	} {
		test.Run(check.name, func(test *testing.T) {
			target := "http://127.0.0.1/v1/" + check.endpoint + "?interval=" + check.interval + "&end_date=2026-12-11T23:59:59&symbol=AAPL&timezone=UTC"
			if got := incompleteSeries(target, []byte(`{"values":[`+check.rows+`]}`)); got != check.partial {
				test.Fatalf("partial = %t, want %t", got, check.partial)
			}
		})
	}
}

func TestUnconfirmedDatesKeepNormalCacheLifetime(test *testing.T) {
	for _, check := range []struct{ name, symbol, end, body string }{
		{"stock probe", "LAB00001", "2026-12-12", `{"meta":{"type":"Common Stock"},"values":[{"datetime":"2026-12-11","close":101.75}]}`},
		{"stock holiday", "AAPL", "2026-11-26", `{"values":[{"datetime":"2026-11-25","close":10}]}`},
	} {
		test.Run(check.name, func(test *testing.T) {
			params := url.Values{"interval": {"1day"}, "symbol": {check.symbol}, "end_date": {check.end}}
			if incompleteSeries("http://127.0.0.1/time_series?"+params.Encode(), []byte(check.body)) {
				test.Fatal("a non-trading date is not a missing close")
			}
		})
	}
}

func TestProtectedTargets(test *testing.T) {
	database := openDB(test, ":memory:")
	for _, base := range []string{"", "/relative", "http://example.org", "https://someone@example.org", "https://example.org?apikey=private", "https://example.org/#path", "file:///tmp/market", "http://localhost.example"} {
		if _, err := New(database, base, "dummy-test-key", 10); err == nil {
			test.Error("accepted an unsafe base URL")
		}
	}
	if _, err := New(database, "https://example.org", "", 10); err == nil {
		test.Error("accepted a remote origin without a key")
	}
	if _, err := New(database, "https://example.org", "secret\nvalue", 10); err == nil || strings.Contains(err.Error(), "secret") {
		test.Error("accepted or exposed malformed credentials")
	}
	var redirected atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Store(true) }))
	defer other.Close()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		http.Redirect(writer, req, other.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := testClient(test, database, server.URL, 610)
	for _, endpoint := range []string{"", "//host", "/quote", "../news", "https://example.org", `quote\foo`, "quote?foo", "quote#foo", "%2fnews", strings.Repeat("a", 1000)} {
		if _, err := client.Get(test.Context(), endpoint, nil, 0); !errors.Is(err, errInvalid) {
			test.Errorf("invalid endpoint returned %v", err)
		}
	}
	for _, params := range []url.Values{{"APIkey": {"secret"}}, {"callback": {"fn"}}, {"field": {strings.Repeat("a", maxQueryBytes)}}} {
		if _, err := client.Get(test.Context(), "quote", params, 0); !errors.Is(err, errInvalid) {
			test.Errorf("invalid parameters returned %v", err)
		}
	}
	for _, params := range []url.Values{{"symbol": {"EVAL:A"}}, {"SYMBOLS": {"AAPL, eval:z"}}, {"symbol": {"MSFT", "eval:B"}}} {
		if _, err := client.Get(test.Context(), "quote", params, 0); !errors.Is(err, ErrNotFound) {
			test.Errorf("synthetic symbol returned %v", err)
		}
	}
	if client.Stats().Used != 0 {
		test.Fatal("invalid requests consumed credits")
	}
	if _, err := client.Get(test.Context(), "news", nil, 0); err == nil || redirected.Load() {
		test.Fatal("followed or accepted redirect")
	}
}

func TestProviderErrors(test *testing.T) {
	fixtures := []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"missing", 404, "private", ErrNotFound},
		{"empty", 204, "", ErrNotFound},
		{"missing_json", 200, `{"code":404,"message":"private"}`, ErrNotFound},
		{"symbol", 200, `{"code":"400","message":"**symbol** or **figi** parameter is missing or invalid","status":"error"}`, ErrNotFound},
		{"etf", 400, `{"message":"Earnings not available for this symbol"}`, ErrNotFound},
		{"stocks_only", 400, `{"message":"This endpoint is only available for stocks"}`, ErrNotFound},
		{"no_data", 200, `{"status":"error","message":"No data available"}`, ErrNotFound},
		{"interval", 200, `{"status":"error","code":400,"message":"invalid interval private"}`, errRejected},
		{"plan", 400, `{"status":"error","message":"not available for your plan"}`, errRejected},
		{"forbidden", 403, `{"status":"error","message":"not available for this plan"}`, errRejected},
		{"outage", 503, `{"status":"error","message":"no data private"}`, errUnavailable},
		{"outage_json", 200, `{"code":500,"message":"private"}`, errUnavailable},
		{"broken", 200, `{"private":`, errUnavailable},
		{"oversized", 200, `{"value":"` + strings.Repeat("a", maxBodyBytes) + `"}`, errUnavailable},
		{"success", 200, `{"earnings":[]}`, nil},
		{"array", 200, `[{"data":1}]`, nil},
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		for _, fixture := range fixtures {
			if req.URL.Path == "/"+fixture.name {
				writer.WriteHeader(fixture.status)
				_, _ = io.WriteString(writer, fixture.body)
				return
			}
		}
		test.Error("unexpected provider request")
	}))
	defer server.Close()
	client := testClient(test, openDB(test, ":memory:"), server.URL, 610)
	for _, fixture := range fixtures {
		test.Run(fixture.name, func(test *testing.T) {
			requests := client.Stats().Requests
			for range 2 {
				body, err := client.Get(test.Context(), fixture.name, nil, time.Hour)
				if !errors.Is(err, fixture.want) || (err != nil && (len(body) != 0 || strings.Contains(err.Error(), "private"))) {
					test.Fatalf("expected %v, got %v, payload length %d", fixture.want, err, len(body))
				}
				if err == nil && string(body) != fixture.body {
					test.Fatal("successful payload changed")
				}
			}
			want := uint64(2)
			if fixture.want == nil || fixture.want == ErrNotFound {
				want = 1
			}
			if got := client.Stats().Requests - requests; got != want {
				test.Fatalf("made %d requests, expected %d", got, want)
			}
		})
	}
}

func TestPruneDropsExpiredThenOldest(test *testing.T) {
	database := openDB(test, ":memory:")
	client := testClient(test, database, "http://127.0.0.1", 610)
	for index := range 4 {
		expires := testMinute.Add(time.Hour)
		if index == 3 {
			expires = testMinute
		}
		if _, err := database.Exec(`INSERT INTO gateway_cache VALUES (?, ?, ?, ?)`, index, 0, expires.UnixNano(), []byte("{}")); err != nil {
			test.Fatal(err)
		}
	}
	if err := client.prune(test.Context(), 2*(rowCost+2)); err != nil {
		test.Fatal(err)
	}
	var count, oldest, newest int
	if err := database.QueryRow(`SELECT count(*), min(key), max(key) FROM gateway_cache`).Scan(&count, &oldest, &newest); err != nil || count != 2 || oldest != 1 || newest != 2 {
		test.Fatalf("wrong cache contents: %d rows, min %d max %d: %v", count, oldest, newest, err)
	}
}
