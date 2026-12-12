package controller

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
	"modernc.org/sqlite"
)

func pressureInbox(test *testing.T, public client, owner string) []repository.Alert {
	test.Helper()
	body := public.do(test, "GET", "/users/"+owner+"/alerts", "", 200)
	return decode[struct{ Alerts []repository.Alert }](test, body).Alerts
}

func TestEvalRejectsMalformedTimeBeforeCommit(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	public.create(test, evalRule)
	const body = `{"ticks":[
		{"symbol":"EVAL:A","price":104,"timestamp":"2026-01-03T00:00:00Z"},
		{"symbol":"EVAL:B","price":105,"timestamp":%q}]}`
	for _, stamp := range []string{
		"2026-01-02T00:00:00+24:00", "2026-01-02T00:00:00+00:60",
		"2026-01-02T0:00:00Z", "2026-01-02T00:00:00,1Z",
	} {
		problem := public.do(test, "POST", "/eval/ticks", fmt.Sprintf(body, stamp), 400)
		if !strings.Contains(problem, "ticks[1]") {
			test.Fatalf("missing request-local position for %q: %s", stamp, problem)
		}
	}
	if got := api.Engine.Stats(); got.Ticks != 0 || got.Commits != 0 || len(pressureInbox(test, public, "demo")) != 0 {
		test.Fatalf("malformed timestamp committed a prefix: %+v", got)
	}
	public.do(test, "POST", "/eval/ticks", fmt.Sprintf(body, "2026-01-02T07:00:00.123456789+07:00"), 200)
	alerts := pressureInbox(test, public, "demo")
	if len(alerts) != 2 || alerts[1].Triggered.Format(time.RFC3339Nano) != "2026-01-02T00:00:00.123456789Z" {
		test.Fatalf("valid offset timestamp changed: %+v", alerts)
	}
}

func TestEvalConcurrentCommitFailureAndRetry(test *testing.T) {
	api, file := testAPI(test)
	public := client{handler: api.Router()}
	const gate = `{"left":{"price":{}},"op":"gt","right":{"value":100}}`
	owners := map[string]map[string]string{"desk": {}, "peer": {}}
	add := func(owner, name, condition string) string {
		test.Helper()
		id, err := api.Engine.Create(owner, rule.Rule{Name: name, Symbols: []string{"EVAL:A", "EVAL:B"}, Condition: json.RawMessage(condition)})
		if err != nil {
			test.Fatal(err)
		}
		owners[owner][id] = name
		return id
	}
	for index := range 129 {
		add("desk", fmt.Sprintf("gate %d", index), gate)
	}
	add("desk", "nested", `{"any":[`+gate+`]}`)
	peer := add("peer", "reversed", `{"left":{"value":100},"op":"crosses_below","right":{"price":{}}}`)
	const tick = `{"symbol":"EVAL:%s","price":%d,"timestamp":"2026-01-01T00:00:%02dZ"}`
	batch := func(ticks ...string) string { return `{"ticks":[` + strings.Join(ticks, ",") + `]}` }
	public.do(test, "POST", "/eval/ticks", batch(fmt.Sprintf(tick, "A", 80, 1), fmt.Sprintf(tick, "B", 80, 1)), 200)
	before := api.Engine.Stats()
	const callers = 8
	run := func(validStatus int) {
		test.Helper()
		start := make(chan struct{})
		var workers sync.WaitGroup
		submit := func(body string, status int, expected string) {
			workers.Go(func() {
				request := httptest.NewRequest("POST", "/eval/ticks", strings.NewReader(body))
				reply := httptest.NewRecorder()
				<-start
				public.handler.ServeHTTP(reply, request)
				if reply.Code != status || !strings.Contains(reply.Body.String(), expected) {
					test.Errorf("%s: expected %d containing %q, got %d: %s", body, status, expected, reply.Code, reply.Body)
				}
			})
		}
		expected := `{"accepted":6}`
		if validStatus == 503 {
			expected = "storage unavailable"
		}
		for lane := range callers {
			highA, highB := fmt.Sprintf(tick, "A", 101+lane, 3), fmt.Sprintf(tick, "B", 201+lane, 2)
			submit(batch(fmt.Sprintf(tick, "A", 1+lane, 3), fmt.Sprintf(tick, "B", 51+lane, 2), highA, highB, highA, highB), validStatus, expected)
		}
		future := fmt.Sprintf(tick, "A", 777, 59)
		submit(batch(future, fmt.Sprintf(tick, "B", 888, 58), fmt.Sprintf(tick, "A", 1, 57)), 400, "ticks[2]")
		submit(batch(future, fmt.Sprintf(tick, "B", 0, 58)), 400, "ticks[1]")
		submit(batch(future, `{"symbol":"EVAL:B","price":"broken"}`), 400, "ticks[1]")
		close(start)
		workers.Wait()
	}
	_, err := file.Exec(`CREATE TABLE reject_commit (missing TEXT REFERENCES rules(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER reject_firing AFTER INSERT ON alerts BEGIN INSERT INTO reject_commit VALUES ('absent'); END`)
	if err != nil {
		test.Fatal(err)
	}
	run(503)
	if got := api.Engine.Stats(); got != before || len(pressureInbox(test, public, "desk")) != 0 || len(pressureInbox(test, public, "peer")) != 0 {
		test.Fatalf("failed COMMIT published alerts or counters: %+v", got)
	}
	if _, err := file.Exec(`DROP TRIGGER reject_firing`); err != nil {
		test.Fatal(err)
	}
	run(200)
	if got := api.Engine.Stats(); got.Ticks != 2+6*callers || got.Alerts != 2*callers*uint64(len(owners["desk"])+len(owners["peer"])) {
		test.Fatalf("unexpected durable totals: %+v", got)
	}
	seen := make(map[string]bool)
	for owner, names := range owners {
		type firing struct {
			id, symbol string
			price      float64
		}
		want := make(map[firing]float64)
		for id := range names {
			for lane := range callers {
				want[firing{id, "EVAL:A", float64(101 + lane)}] = float64(1 + lane)
				want[firing{id, "EVAL:B", float64(201 + lane)}] = float64(51 + lane)
			}
		}
		for _, alert := range pressureInbox(test, public, owner) {
			values := decode[rule.Values](test, string(alert.Values))
			key := firing{alert.RuleID, alert.Symbol, values.Price}
			previous, exists := want[key]
			if !exists || seen[alert.ID] || alert.ID == "" || values.Name != names[alert.RuleID] || values.Previous["price"] != previous || values.Current["price"] != values.Price {
				test.Fatalf("%s: duplicate or contaminated firing %s %+v: %s", owner, alert.ID, key, alert.Values)
			}
			seen[alert.ID] = true
			delete(want, key)
		}
		if len(want) != 0 {
			test.Fatalf("%s: missing %d firings", owner, len(want))
		}
	}
	for _, symbol := range []string{"EVAL:A", "EVAL:B"} {
		trace, err := api.Engine.Trace("peer", peer, symbol, 256)
		if err != nil || trace.Observed != 1+3*callers || len(trace.Frames) != int(trace.Observed) {
			test.Fatalf("%s: unexpected trace length %d/%d: %v", symbol, len(trace.Frames), trace.Observed, err)
		}
		for index, frame := range trace.Frames {
			if frame.Symbol != symbol || frame.Fired != (index%3 == 2) {
				test.Fatalf("%s: wrong rearm at frame %d: %+v", symbol, index, frame)
			}
		}
	}
}

func TestEvalKillDuringFanout(test *testing.T) {
	const retry = `{"ticks":[
		{"symbol":"EVAL:A","price":91,"timestamp":"2026-01-01T00:01:00Z"},
		{"symbol":"EVAL:B","price":121,"timestamp":"2026-01-01T00:01:00Z"},
		{"symbol":"EVAL:A","price":122,"timestamp":"2026-01-01T00:02:00Z"},
		{"symbol":"EVAL:B","price":79,"timestamp":"2026-01-01T00:02:00Z"}]}`
	open := func(path string) (client, *repository.File) {
		test.Helper()
		file, err := repository.Open(path, 4)
		if err != nil {
			test.Fatal(err)
		}
		test.Cleanup(func() { _ = file.Close() })
		core, err := engine.New(file.DB)
		if err != nil {
			test.Fatal(err)
		}
		return client{handler: API{Engine: core}.Router()}, file
	}
	if path := os.Getenv("TEST_EVAL_FANOUT_DB"); path != "" {
		sqlite.MustRegisterScalarFunction("interrupt_fanout", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			return nil, syscall.Kill(os.Getpid(), syscall.SIGKILL)
		})
		public, file := open(path)
		public.create(test, evalRule)
		public.do(test, "POST", "/users/candles/rules", `{"name":"SMA","symbols":["EVAL:A","EVAL:B"],
			"condition":{"left":{"indicator":{"name":"sma","time_period":1,"interval":"1min"}},"op":"gt","right":{"value":100}}}`, 201)
		public.do(test, "POST", "/eval/ticks", `{"ticks":[
			{"symbol":"EVAL:A","price":120,"timestamp":"2026-01-01T00:00:00Z"},
			{"symbol":"EVAL:B","price":77,"timestamp":"2026-01-01T00:00:00Z"}]}`, 200)
		if _, err := file.Exec(`CREATE TRIGGER interrupt AFTER INSERT ON alerts WHEN NEW.owner='candles' AND NEW.symbol='EVAL:B'
			BEGIN SELECT interrupt_fanout(); END`); err != nil {
			test.Fatal(err)
		}
		public.do(test, "POST", "/eval/ticks", retry, 200)
		test.Fatal("writer survived the interruption")
	}
	path := filepath.Join(test.TempDir(), "interrupted.db")
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEvalKillDuringFanout$")
	child.Env = []string{"TEST_EVAL_FANOUT_DB=" + path}
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		test.Fatalf("writer did not die in the transaction: %v: %s", err, output)
	}
	public, file := open(path)
	if _, err := file.Exec(`DROP TRIGGER interrupt`); err != nil {
		test.Fatal(err)
	}
	before := pressureInbox(test, public, "demo")
	if len(before) != 1 || before[0].Symbol != "EVAL:A" || len(pressureInbox(test, public, "candles")) != 0 {
		test.Fatal("recovery lost the acknowledged batch or exposed uncommitted firings")
	}
	public.do(test, "POST", "/eval/ticks", retry, 200)
	prices, candles := pressureInbox(test, public, "demo"), pressureInbox(test, public, "candles")
	if len(prices) != 3 || prices[0].ID != before[0].ID || prices[1].Symbol != "EVAL:B" || prices[2].Symbol != "EVAL:A" ||
		len(candles) != 2 || candles[0].Symbol != "EVAL:A" || candles[1].Symbol != "EVAL:B" {
		test.Fatalf("retry after crash: prices=%+v candles=%+v", prices, candles)
	}
	for index, prior := range []float64{77, 91} {
		values := decode[rule.Values](test, string(prices[index+1].Values))
		if values.Previous["price"] != prior {
			test.Fatalf("wrong prior price after recovery: %+v", values)
		}
	}
}
