package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	rulesPath  = "/users/demo/rules"
	alertsPath = "/users/demo/alerts"
	evalRule   = `{"name":"Above 100","symbols":["EVAL:A","EVAL:B"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`
)

func testAPI(test *testing.T) (API, *repository.File) {
	test.Helper()
	file, err := repository.Open(filepath.Join(test.TempDir(), "engine.sqlite"), 4)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := file.Close(); err != nil {
			test.Error(err)
		}
	})
	core, err := engine.New(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	return API{Engine: core}, file
}

type client struct {
	handler http.Handler
}

func (client client) do(test *testing.T, method, path, body string, status int) string {
	test.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	client.handler.ServeHTTP(recorder, request)
	if recorder.Code != status || !strings.HasPrefix(recorder.Header().Get("Content-Type"), "application/json") || !json.Valid(recorder.Body.Bytes()) {
		test.Fatalf("%s %s: expected JSON status %d, got %d: %.500s", method, path, status, recorder.Code, recorder.Body)
	}
	response := recorder.Body.String()
	if status >= 400 {
		problem := decode[map[string]string](test, response)
		if len(problem) != 1 || problem["error"] == "" {
			test.Fatalf("%s %s: expected a single error string, got %s", method, path, response)
		}
	}
	return response
}

func decode[Value any](test *testing.T, body string) Value {
	test.Helper()
	var result Value
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		test.Fatalf("decode %.500s: %v", body, err)
	}
	return result
}

func (client client) create(test *testing.T, body string) string {
	test.Helper()
	result := decode[map[string]string](test, client.do(test, "POST", rulesPath, body, 201))
	if len(result) != 1 || result["rule_id"] == "" {
		test.Fatalf("unexpected creation response: %v", result)
	}
	return result["rule_id"]
}

func TestEvalIsPublicAndSyntheticOnly(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	public.do(test, "POST", "/eval/ticks", "{", 400)
	const body = `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2001-01-01T00:00:00Z"}]}`
	public.do(test, "POST", "/eval/ticks", strings.Replace(body, "EVAL:A", "BTC/USD", 1), 400)
	if got := public.do(test, "POST", "/eval/ticks", body, 200); got != `{"accepted":1}` || api.Engine.Stats().Ticks != 1 {
		test.Fatalf("expected one accepted public tick, got %s", got)
	}
}

func TestRequestValidation(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	for _, input := range []struct{ method, path, body, reason string }{
		{"GET", "/users/%20/rules", "", "user_id"},
		{"GET", "/users/" + strings.Repeat("a", 257) + "/rules", "", "user_id"},
		{"POST", rulesPath, "{", "invalid JSON"},
		{"POST", rulesPath, evalRule + " {}", "exactly one"},
		{"POST", rulesPath, `{"unexpected":42}`, "unknown field"},
		{"POST", rulesPath, strings.Repeat(" ", 1<<20) + evalRule, "too large"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"all":[{"any":[]}]}}`, "condition.all[0].any"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"2h"}},"op":"lt","right":{"value":40}}}`, "indicator.interval"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"macd","interval":"1day","output":"missing"}},"op":"lt","right":{"value":40}}}`, "macd_signal"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"bbands","interval":"5min","output":"missing"}},"op":"lt","right":{"value":40}}}`, "upper_band"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min"}},"op":"gt","right":{"field":"earnings.earnings.0.eps"}}}`, "do not mix"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"gt","right":{"indicator":{"name":"ema","interval":"1h"}}}}`, "do not mix"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"field":"API_usage.limit"},"op":"gt","right":{"value":0}}}`, "market data endpoint"},
		{"POST", rulesPath, `{"name":"bad","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"api_usage","interval":"1day"}},"op":"gt","right":{"value":0}}}`, "technical indicator"},
		{"GET", alertsPath + "?since=2026-01-01", "", "since"},
		{"GET", alertsPath + "?since=2262-01-01T00:00:00Z", "", "since"},
		{"GET", alertsPath + "?limit=-1", "", "limit"},
		{"GET", alertsPath + "?limit=100001", "", "limit"},
	} {
		if response := public.do(test, input.method, input.path, input.body, 400); !strings.Contains(response, input.reason) {
			test.Errorf("%s: expected %q in %s", input.path, input.reason, response)
		}
	}
	for _, body := range []string{
		`{"ticks":[]}`, `{"ticks":[{"unexpected":42}]}`,
		`{"ticks":[{"symbol":"AAPL","price":1,"timestamp":"2001-01-01T00:00:00Z"}]}`,
		`{"ticks":[{"symbol":"EVAL:A","price":0,"timestamp":"2001-01-01T00:00:00Z"}]}`,
		`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"not-a-time"}]}`,
	} {
		public.do(test, "POST", "/eval/ticks", body, 400)
	}
	if stats := api.Engine.Stats(); stats.Rules != 0 || stats.Ticks != 0 {
		test.Fatalf("invalid input changed engine state: %+v", stats)
	}
}

func TestPublicIndicatorSelectors(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	for _, check := range []struct{ name, interval, selector, want string }{
		{"macd", "1min", `"output":"signal"`, "macd_signal"},
		{"macd", "1day", `"output":"histogram"`, "macd_hist"},
		{"bbands", "5min", `"output":"value"`, "middle_band"},
		{"rsi", "1day", `"output":"value"`, "rsi"},
		{"rsi", "1min", `"output":"RSI"`, "rsi"},
		{"ema", "1h", `"output":" ema "`, "ema"},
		{"macd", "5min", `"OUTPUT":"signal","field":"macd_signal"`, "macd_signal"},
		{"bbands", "1day", `"field":"upper"`, "upper_band"},
	} {
		body := fmt.Sprintf(`{"name":"Test","symbols":["AAPL"],"condition":{"any":[{"left":{"value":0},"op":"lt","right":{"indicator":{"name":%q,"interval":%q,%s}}}]}}`, check.name, check.interval, check.selector)
		response := public.do(test, "POST", rulesPath, body, 400)
		if !strings.Contains(response, "condition.any[0].right") || !strings.Contains(response, "choose "+check.want) && !strings.Contains(response, ", "+check.want) {
			test.Errorf("%s: expected a location and canonical selector, got %s", body, response)
		}
	}
	if got := api.Engine.Stats().Rules; got != 0 {
		test.Fatalf("saved %d invalid rules", got)
	}
	const condition = `{"left":{"indicator":{"name":"macd","interval":"1min","output":"macd_signal"}},"op":"gt","right":{"value":0}}`
	const body = `{"name":"Signal","symbols":["EVAL:A","AAPL"],"condition":` + condition + `}`
	const ticks = `"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2001-01-01T00:00:00Z"}]`
	id := public.create(test, body)
	public.do(test, "POST", "/eval/ticks", `{`+ticks+`}`, 200)
	for path, valid := range map[string]string{
		"/replay":                         `{"rule":` + body + `,` + ticks + `}`,
		rulesPath + "/" + id + "/compare": `{"symbol":"EVAL:A","observed":1,"limit":1,"condition":` + condition + `}`,
	} {
		public.do(test, "POST", path, valid, 200)
		invalid := strings.Replace(valid, "macd_signal", "signal", 1)
		if response := public.do(test, "POST", path, invalid, 400); !strings.Contains(response, "macd_signal") {
			test.Errorf("%s: expected a canonical selector, got %s", path, response)
		}
	}
}

func TestEvalSymbolsRequireStreamRules(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	for _, check := range []struct{ mode, body string }{
		{"news", `"condition":{"news":{}}`},
		{"daily", `"mode":"daily","condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}`},
		{"daily", `"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","output":"rsi"}},"op":"lt","right":{"value":30}}`},
		{"daily", `"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"field":"quote.close"}}]}`},
	} {
		for symbols, index := range map[string]string{`["EVAL:A"]`: "symbols[0]", `["aapl","AAPL","eval:b"]`: "symbols[2]"} {
			body := `{"name":"Test","symbols":` + symbols + `,` + check.body + `}`
			response := public.do(test, "POST", rulesPath, body, 400)
			for _, reason := range []string{index, "EVAL:", "stream", check.mode} {
				if !strings.Contains(response, reason) {
					test.Errorf("%s: expected %q in %s", body, reason, response)
				}
			}
		}
	}
	if got := public.do(test, "GET", rulesPath, "", 200); got != `{"rules":[]}` {
		test.Fatal(got)
	}
}

func TestLegacyRulesRemainReadableButCannotBeResubmitted(test *testing.T) {
	_, file := testAPI(test)
	const leaf = `{"left":{"indicator":{"name":"macd","interval":"1min","output":"signal"}},"op":"gt","right":{"value":0}}`
	for _, stored := range []rule.Rule{
		{ID: "legacy-output", Mode: "stream", Condition: json.RawMessage(`{"all":[` + leaf + `,` + leaf + `,` + leaf + `]}`)},
		{ID: "legacy-news", Mode: "news", Condition: json.RawMessage(`{"news":{}}`)},
		{ID: "legacy-field", Mode: "daily", Condition: json.RawMessage(`{"left":{"field":"quote.close"},"op":"gt","right":{"value":0}}`)},
	} {
		stored.Name, stored.Symbols = stored.ID, []string{"EVAL:A"}
		if err := repository.Insert(file.DB, repository.Record{User: "demo", Rule: stored, Created: time.Now()}); err != nil {
			test.Fatal(err)
		}
	}
	core, err := engine.New(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	public := client{handler: API{Engine: core}.Router()}
	listed := decode[struct{ Rules []json.RawMessage }](test, public.do(test, "GET", rulesPath, "", 200)).Rules
	if len(listed) != 3 {
		test.Fatalf("restored %d rules", len(listed))
	}
	for _, body := range listed {
		public.do(test, "POST", rulesPath, string(body), 400)
	}
	if sub, err := core.Find("demo", "legacy-output"); err != nil || sub.Plan.Indicators[0].Output != "macd_signal" {
		test.Fatalf("legacy signal not restored: %v", err)
	}
}

func TestRuleLifecycleIsScopedToUser(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	id := public.create(test, `{"name":"  Reports  ","symbols":["aapl","AAPL","msft"],"condition":{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}}`)
	newsID := public.create(test, `{"name":"Releases","symbols":["AAPL"],"condition":{"news":{}}}`)
	listed := decode[struct{ Rules []rule.Rule }](test, public.do(test, "GET", rulesPath, "", 200)).Rules
	if len(listed) != 2 || listed[0].ID != id || listed[0].Name != "Reports" || listed[0].Mode != "daily" || !slices.Equal(listed[0].Symbols, []string{"AAPL", "MSFT"}) || listed[1].ID != newsID || listed[1].Mode != "news" {
		test.Fatalf("unexpected saved rules: %+v", listed)
	}
	if got := public.do(test, "GET", "/users/other/rules", "", 200); got != `{"rules":[]}` {
		test.Fatal(got)
	}
	public.do(test, "DELETE", "/users/other/rules/"+id, "", 404)
	public.do(test, "GET", "/users/other/rules/"+id+"/backtest", "", 404)
	for _, ruleID := range []string{id, newsID} {
		if got := public.do(test, "DELETE", rulesPath+"/"+ruleID, "", 200); got != `{"deleted":true}` {
			test.Fatal(got)
		}
		public.do(test, "DELETE", rulesPath+"/"+ruleID, "", 404)
	}
	if got := public.do(test, "GET", rulesPath, "", 200); got != `{"rules":[]}` {
		test.Fatal(got)
	}
}

func TestRuleSnapshotConditionalRead(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	read := func(validator string, status, count int) string {
		test.Helper()
		request := httptest.NewRequest("GET", rulesPath, nil)
		request.Header.Set("If-None-Match", validator)
		result := httptest.NewRecorder()
		public.handler.ServeHTTP(result, request)
		tag := result.Header().Get("ETag")
		if tag == "" || result.Code != status || status == 304 && result.Body.Len() != 0 {
			test.Fatalf("response %d, ETag %q, body %s", result.Code, tag, result.Body.String())
		}
		if status == 200 && len(decode[struct{ Rules []rule.Rule }](test, result.Body.String()).Rules) != count {
			test.Fatal(result.Body.String())
		}
		return tag
	}
	empty := read("", 200, 0)
	read(empty, 304, 0)
	first := public.create(test, evalRule)
	tag := read(empty, 200, 1)
	public.do(test, "POST", "/users/other/rules", evalRule, 201)
	read(tag, 304, 0)
	read(`"other", W/`+tag, 304, 0)
	read(strings.Trim(tag, `"`), 200, 1)
	public.create(test, evalRule)
	second := read(tag, 200, 2)
	public.do(test, "DELETE", rulesPath+"/"+first, "", 200)
	read(second, 200, 1)
}

func TestEvalBatchIsAtomicAndInboxIsImmediatelyReadable(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	id := public.create(test, evalRule)
	invalid := `{"ticks":[
		{"symbol":"EVAL:A","price":101,"timestamp":"2001-01-01T00:00:03Z"},
		{"symbol":"EVAL:B","price":101,"timestamp":"2001-01-01T00:00:02Z"},
		{"symbol":"EVAL:A","price":99,"timestamp":"2001-01-01T00:00:01Z"}]}`
	if got := public.do(test, "POST", "/eval/ticks", invalid, 400); !strings.Contains(got, "ticks[2]") || !strings.Contains(got, "before the previous tick") {
		test.Fatal(got)
	}
	if got := public.do(test, "GET", alertsPath, "", 200); got != `{"alerts":[]}` || api.Engine.Stats().Ticks != 0 {
		test.Fatalf("partially applied batch: %s", got)
	}
	valid := `{"ticks":[
		{"symbol":"EVAL:A","price":101,"timestamp":"2001-01-01T00:00:01.123456789Z"},
		{"symbol":"EVAL:A","price":102,"timestamp":"2001-01-01T00:00:01.123456789Z"},
		{"symbol":"EVAL:B","price":110,"timestamp":"2001-01-01T00:00:00Z"},
		{"symbol":"EVAL:A","price":100,"timestamp":"2001-01-01T00:00:02Z"},
		{"symbol":"EVAL:A","price":103,"timestamp":"2001-01-01T00:00:03Z"}]}`
	if got := public.do(test, "POST", "/eval/ticks", valid, 200); got != `{"accepted":5}` {
		test.Fatalf("unexpected acknowledgement: %s", got)
	}
	inbox := func(query string) []repository.Alert {
		test.Helper()
		return decode[struct{ Alerts []repository.Alert }](test, public.do(test, "GET", alertsPath+query, "", 200)).Alerts
	}
	alerts := inbox("")
	if len(alerts) != 3 || alerts[0].Symbol != "EVAL:A" || alerts[1].Symbol != "EVAL:B" || alerts[2].Symbol != "EVAL:A" {
		test.Fatalf("expected three rising edges in detection order: %+v", alerts)
	}
	seen := make(map[string]bool)
	for index, alert := range alerts {
		if alert.ID == "" || seen[alert.ID] || alert.RuleID != id || alert.Detected.IsZero() || (index > 0 && alert.Detected.Before(alerts[index-1].Detected)) {
			test.Fatalf("invalid alert identity or order: %+v", alert)
		}
		seen[alert.ID] = true
	}
	values := decode[rule.Values](test, string(alerts[2].Values))
	if alerts[0].Triggered.Format(time.RFC3339Nano) != "2001-01-01T00:00:01.123456789Z" || values.Price != 103 || values.Previous["price"] != 100.0 || values.Current["price"] != 103.0 {
		test.Fatalf("market time or operand values lost: %v %+v", alerts[0].Triggered, values)
	}
	since := func(stamp time.Time) string { return "?since=" + url.QueryEscape(stamp.Format(time.RFC3339Nano)) }
	if got := inbox(since(alerts[0].Detected)); len(got) != 3 || got[0].ID != alerts[0].ID {
		test.Fatalf("since must include the boundary detection: %+v", got)
	}
	if got := inbox(since(alerts[2].Detected.Add(time.Nanosecond))); len(got) != 0 {
		test.Fatalf("unexpected later alerts: %+v", got)
	}
	if got := inbox("?limit=2"); len(got) != 2 || got[0].ID != alerts[1].ID || got[1].ID != alerts[2].ID {
		test.Fatalf("expected newest two in ascending order: %+v", got)
	}
	public.do(test, "POST", "/eval/ticks", valid, 400)
	public.do(test, "DELETE", rulesPath+"/"+id, "", 200)
	if got := public.do(test, "GET", "/users/other/alerts", "", 200); got != `{"alerts":[]}` || len(inbox("")) != 3 {
		test.Fatal("alerts must stay with their owner after deletion")
	}
}

func TestTraceShowsOnlyRecentDecisionsForTheSelectedSymbol(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	id := public.create(test, `{"name":"One close","symbols":["EVAL:A","EVAL:B"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":100}}}`)
	path := rulesPath + "/" + id + "/trace"
	public.do(test, "POST", "/eval/ticks", `{"ticks":[
		{"symbol":"EVAL:A","price":110,"timestamp":"2001-01-01T00:00:00Z"},
		{"symbol":"EVAL:A","price":99,"timestamp":"2001-01-01T00:01:00Z"},
		{"symbol":"EVAL:B","price":75,"timestamp":"2001-01-01T00:01:30Z"}]}`, 200)
	trace := decode[engine.Trace](test, public.do(test, "GET", path+"?limit=1", "", 200))
	if trace.Symbol != "EVAL:A" || trace.Observed != 2 || trace.Nodes != 1 || len(trace.Frames) != 1 || !trace.Frames[0].Fired {
		test.Fatalf("expected the last decision for the first symbol: %+v", trace)
	}
	if len(trace.Studies) != 1 || !trace.Studies[0].Ready || trace.Studies[0].Close != 99 || trace.Frames[0].Values.Current[trace.Studies[0].Key] != 110.0 {
		test.Fatalf("expected separate provisional and closed values: %+v", trace)
	}
	other := decode[engine.Trace](test, public.do(test, "GET", path+"?symbol=EVAL:B", "", 200))
	if other.Observed != 1 || len(other.Frames) != 1 || other.Frames[0].Symbol != "EVAL:B" || other.Frames[0].Match {
		test.Fatalf("unexpected second symbol: %+v", other)
	}
	for _, query := range []string{"?symbol=EVAL:C", "?limit=0", "?limit=257"} {
		public.do(test, "GET", path+query, "", 400)
	}
	public.do(test, "GET", "/users/other/rules/"+id+"/trace", "", 404)
}

func TestReplayIsColdAndIsolated(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	public.create(test, evalRule)
	public.do(test, "POST", "/eval/ticks", `{"ticks":[{"symbol":"EVAL:A","price":90,"timestamp":"2001-01-01T00:00:30Z"}]}`, 200)
	body := `{"rule":{"name":"Two closes","symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":100}}},
		"ticks":[
			{"symbol":"EVAL:A","price":110,"timestamp":"2001-01-01T00:00:00Z"},
			{"symbol":"EVAL:A","price":112,"timestamp":"2001-01-01T00:01:00Z"},
			{"symbol":"EVAL:A","price":25,"timestamp":"2001-01-01T00:02:00Z"},
			{"symbol":"EVAL:A","price":20,"timestamp":"2001-01-01T00:02:30Z"}]}`
	before := api.Engine.Stats()
	response := public.do(test, "POST", "/replay", body, 200)
	frames := decode[struct{ Frames []engine.Decision }](test, response).Frames
	if len(frames) != 4 || frames[0].Match || frames[1].Match || !frames[2].Match || !frames[2].Fired || !frames[3].Match || frames[3].Fired {
		test.Fatalf("unexpected replay decisions: %s", response)
	}
	values := frames[2].Values
	if len(values.Tests) != 1 || !values.Tests[0].Match || values.Current[values.Tests[0].Left] != 111.0 || values.Price != 25 {
		test.Fatalf("expected two closed candles, not current price: %+v", values)
	}
	if got := public.do(test, "POST", "/replay", body, 200); got != response || api.Engine.Stats() != before {
		test.Fatal("replay changed persistent state or depended on another run")
	}
	public.do(test, "POST", "/replay", strings.Replace(body, "EVAL:A", "EVAL:B", 1), 400)
	public.do(test, "POST", "/replay", strings.Replace(body, "1min", "1day", 1), 400)
	if got := public.do(test, "GET", alertsPath, "", 200); got != `{"alerts":[]}` {
		test.Fatalf("replay wrote alerts: %s", got)
	}
	public.do(test, "POST", "/eval/ticks", `{"ticks":[{"symbol":"EVAL:A","price":101,"timestamp":"2001-01-01T00:01:00Z"}]}`, 200)
	if got := api.Engine.Stats().Alerts; got != 1 {
		test.Fatalf("expected original rule to fire once, got %d", got)
	}
}

func TestBacktestUsesSavedRuleAndClosedDates(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	id := public.create(test, `{"name":"Close","mode":"daily","symbols":["aapl"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}}`)
	path := rulesPath + "/" + id + "/backtest"
	public.do(test, "GET", path, "", 503)
	for _, days := range []string{"0", "4999", "1.5"} {
		public.do(test, "GET", path+"?days="+days, "", 400)
	}
	for _, body := range []string{
		evalRule,
		`{"name":"News","symbols":["AAPL"],"condition":{"news":{}}}`,
		`{"name":"Minute","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min"}},"op":"gt","right":{"value":1}}}`,
	} {
		public.do(test, "GET", rulesPath+"/"+public.create(test, body)+"/backtest", "", 400)
	}
	var calls []int
	api.Backtest = func(ctx context.Context, plan *rule.Plan, days int) ([]engine.Hit, error) {
		calls = append(calls, days)
		if _, ok := ctx.Deadline(); !ok || plan.Rule.ID != id || plan.Rule.Mode != "daily" || !slices.Equal(plan.Rule.Symbols, []string{"AAPL"}) {
			test.Fatal("expected the stored daily plan and a bounded request context")
		}
		if days == 4998 {
			return nil, errors.New("history unavailable")
		}
		if days == 4997 {
			return nil, fmt.Errorf("%w: reduce days", engine.ErrInvalid)
		}
		return engine.Backtest(plan, "AAPL", []engine.Day{
			{Date: "2026-11-09", Frame: rule.Frame{Valid: true, Price: 100}},
			{Date: "2026-11-10", Frame: rule.Frame{Valid: true, Price: 101}},
			{Date: "2026-11-11", Frame: rule.Frame{Valid: true, Price: 102}},
		}, days), nil
	}
	public.handler = api.Router()
	hits := decode[struct{ Alerts []engine.Hit }](test, public.do(test, "GET", path, "", 200)).Alerts
	if len(hits) != 1 || hits[0].Symbol != "AAPL" || hits[0].Date != "2026-11-10" || hits[0].Values.Price != 101 {
		test.Fatalf("wrong backtest: %+v", hits)
	}
	if got := public.do(test, "GET", path+"?days=1", "", 200); got != `{"alerts":[]}` {
		test.Fatal(got)
	}
	public.do(test, "GET", path+"?days=4998", "", 502)
	public.do(test, "GET", path+"?days=4997", "", 400)
	if !slices.Equal(calls, []int{30, 1, 4998, 4997}) || public.do(test, "GET", alertsPath, "", 200) != `{"alerts":[]}` {
		test.Fatalf("unexpected day windows or persisted backtest alerts: %v", calls)
	}
}

func TestHealthStatusAndFailures(test *testing.T) {
	api, file := testAPI(test)
	public := client{handler: api.Router()}
	if got := public.do(test, "GET", "/healthz", "", 200); strings.TrimSpace(got) != `{"status":"ok"}` {
		test.Fatal(got)
	}
	public.create(test, evalRule)
	if stats := decode[engine.Stats](test, public.do(test, "GET", "/status", "", 200)); stats.Rules != 1 || stats.Symbols != 2 || stats.StreamDemand != 0 {
		test.Fatalf("unexpected counters: %+v", stats)
	}
	public.do(test, "GET", "/missing", "", 404)
	if err := file.DB.Close(); err != nil {
		test.Fatal(err)
	}
	if got := public.do(test, "GET", alertsPath, "", 503); !strings.Contains(got, "storage unavailable") || strings.Contains(got, "database is closed") {
		test.Fatalf("expected a sanitized storage error: %s", got)
	}
	api.Status = func() any { panic("private failure detail") }
	public.handler = api.Router()
	if got := public.do(test, "GET", "/status", "", 500); strings.Contains(got, "private") {
		test.Fatalf("panic details leaked: %s", got)
	}
}
