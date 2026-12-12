package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestDailyScheduleSharesInputsNotDecisions(test *testing.T) {
	core := newCore(test, openFile(test, "daily.db"))
	const first = `{"left":{"field":"statistics.count"},"op":"gt","right":{"value":%d}}`
	const second = `{"left":{"indicator":{"name":"sma","interval":"1day"}},"op":"lt","right":{"price":{}}}`
	for index := range 200 {
		left, right := fmt.Sprintf(first, index), second
		if index%2 == 0 {
			left, right = right, left
		}
		create(test, core, fmt.Sprint(index), `{"all":[`+left+`,`+right+`]}`, "LAB")
	}
	create(test, core, "field-only", fmt.Sprintf(first, 1), "LAB")
	jobs := newSchedule(core, market.History{}, new(atomic.Uint64))
	jobs.refresh(core.Demand(), time.Now())
	if len(jobs.pending) != 2 {
		test.Fatalf("expected two dependency sets, got %d jobs", len(jobs.pending))
	}
	for _, entry := range jobs.pending {
		if len(entry.subs) == 1 && entry.subs[0].User == "field-only" {
			continue
		}
		if len(entry.subs) != 200 {
			test.Fatalf("wrong daily audience: %d", len(entry.subs))
		}
		key := entry.subs[0].Plan.Indicators[0].Key
		series := []engine.Day{{Date: "2026-01-02", Frame: rule.Frame{Valid: true, Price: 10, Values: map[string]float64{key: 9, "statistics.count": 137}}}}
		if err := core.ObserveDays("LAB", series, entry.subs...); err != nil {
			test.Fatal(err)
		}
	}
	if core.Stats().Alerts != 137 {
		test.Fatalf("different thresholds shared an outcome: %+v", core.Stats())
	}
}

func openFile(test *testing.T, name string) *repository.File {
	test.Helper()
	file, err := repository.Open(filepath.Join(test.TempDir(), name), 4)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := file.Close(); err != nil {
			test.Error(err)
		}
	})
	return file
}

func newCore(test *testing.T, file *repository.File) *engine.Engine {
	test.Helper()
	core, err := engine.New(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	return core
}

func create(test *testing.T, core *engine.Engine, user, condition string, symbols ...string) string {
	test.Helper()
	id, err := core.Create(user, rule.Rule{Name: user, Symbols: symbols, Condition: json.RawMessage(condition)})
	if err != nil {
		test.Fatal(err)
	}
	return id
}

func await(test *testing.T, label string, ready func() bool) {
	test.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			test.Fatalf("timeout waiting for %s", label)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func startWorkers(test *testing.T, core *engine.Engine, serve http.HandlerFunc) *Runtime {
	test.Helper()
	server := httptest.NewServer(serve)
	test.Cleanup(server.Close)
	client, err := gateway.New(openFile(test, "cache.db").DB, server.URL, "", 610)
	if err != nil {
		test.Fatal(err)
	}
	runtime := &Runtime{Core: core, REST: client}
	ctx, cancel := context.WithCancel(test.Context())
	runtime.Start(ctx)
	test.Cleanup(func() { cancel(); runtime.Wait() })
	return runtime
}

func TestWarmupHasCapacityDuringDailyBacklog(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	create(test, core, "daily", `{"left":{"field":"statistics.count"},"op":"gt","right":{"value":1}}`, "AA", "BB", "CC", "DD", "EE", "FF", "GG", "HH")
	var busy, warmups atomic.Int32
	release := make(chan struct{})
	runtime := startWorkers(test, core, func(writer http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/statistics" {
			_, _ = fmt.Fprint(writer, `{"count":0}`)
			return
		}
		if req.URL.Query().Get("interval") == "1day" {
			busy.Add(1)
			select {
			case <-release:
			case <-req.Context().Done():
				return
			}
			_, _ = fmt.Fprint(writer, `{"values":[{"datetime":"2025-01-02","close":10}]}`)
			return
		}
		if req.URL.Query().Get("symbol") != "BTC/USD" {
			test.Error("unexpected external warm-up")
		}
		warmups.Add(1)
		_, _ = fmt.Fprint(writer, `{"values":[{"datetime":"2025-01-02 00:01:00","close":10},{"datetime":"2025-01-02 00:00:00","close":12}]}`)
	})
	defer close(release)
	await(test, "occupied background lanes", func() bool { return busy.Load() == 6 })
	const sma = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":10}}`
	id := create(test, core, "live", sma, "BTC/USD", "EVAL:NEVER")
	create(test, core, "other", sma, "BTC/USD")
	await(test, "warm-up commit", func() bool { return len(core.Demand().Cold) == 0 })
	if warmups.Load() != 1 || runtime.REST.Stats().Requests != 7 {
		test.Fatalf("expected one shared warm-up alongside six stalled daily jobs: %+v", runtime.REST.Stats())
	}
	if err := core.Apply(engine.WebSocket, []engine.Tick{{Symbol: "BTC/USD", Time: time.Now().UTC(), Price: 1}}); err != nil {
		test.Fatal(err)
	}
	trace, err := core.Trace("live", id, "BTC/USD", 1)
	if err != nil || len(trace.Frames) != 1 || !trace.Frames[0].Fired || core.Stats().Alerts != 2 {
		test.Fatalf("first tick did not see the shared closed candles: %+v, %v", trace, err)
	}
}

func TestNewsReconcilesAndDeduplicatesOnRecovery(test *testing.T) {
	file := openFile(test, "news.db")
	core := newCore(test, file)
	for _, owner := range []string{"alice", "bob"} {
		create(test, core, owner, `{"news":{}}`, "AAPL", "EVAL:EXCLUDE")
	}
	stamp := time.Now().UTC().Format(time.DateTime)
	for round, want := range []uint64{4, 0} {
		test.Run(fmt.Sprintf("round-%d", round), func(test *testing.T) {
			core = newCore(test, file)
			var calls atomic.Int32
			runtime := startWorkers(test, core, func(writer http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/press_releases" || req.URL.Query().Get("symbol") != "AAPL" {
					test.Error("unexpected news request")
				}
				calls.Add(1)
				_, _ = fmt.Fprintf(writer, `{"press_releases":[{"id":"past","datetime":"2025-01-01 10:00:00","title":"Old"},{"id":42,"datetime":%q,"title":"First"},{"id":"42","datetime":%q,"title":"Amended"},{"id":43,"datetime":%q,"title":"Second"}]}`, stamp, stamp, stamp)
			})
			await(test, "news commit", func() bool { return calls.Load() > 0 && runtime.active.Load() == 0 && runtime.pending.Load() == 0 })
			if calls.Load() != 1 || core.Stats().Alerts != want || runtime.failures.Load() != 0 {
				test.Fatalf("wrong number of releases: %+v", runtime.Status())
			}
		})
	}
}

func TestLiveConsumerRetriesRolledBackBatch(test *testing.T) {
	file := openFile(test, "alerts.db")
	core := newCore(test, file)
	create(test, core, "trader", `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, "BTC/USD")
	if _, err := file.Exec(`CREATE TRIGGER reject BEFORE INSERT ON snapshots BEGIN SELECT RAISE(ABORT,'no disk'); END`); err != nil {
		test.Fatal(err)
	}
	runtime := &Runtime{Core: core, queue: make(chan received, 3)}
	now := time.Now().UTC()
	for _, price := range []float64{2, 1, 2} {
		runtime.queue <- received{engine.Tick{Symbol: "BTC/USD", Price: price, Time: now}, now}
	}
	close(runtime.queue)
	ctx, cancel := context.WithCancel(test.Context())
	defer func() { cancel(); runtime.Wait() }()
	runtime.workers.Go(func() { runtime.consume(ctx) })
	await(test, "failed write", func() bool { return runtime.failures.Load() > 0 })
	if core.Stats().Alerts != 0 || core.Stats().Ticks != 0 || runtime.alertLatency.stats().Count != 0 {
		test.Fatal("published failed transaction")
	}
	if _, err := file.Exec(`DROP TRIGGER reject`); err != nil {
		test.Fatal(err)
	}
	await(test, "retry", func() bool { return runtime.durable.stats().Count == 3 })
	if stats := core.Stats(); stats.Alerts != 2 || stats.Ticks != 3 || stats.Commits != 1 {
		test.Fatalf("wrong result after retry: %+v", stats)
	}
	if stats := runtime.alertLatency.stats(); stats.Count != 2 || stats.Median < 25000 {
		test.Fatalf("expected two persisted firings including retry wait, got %+v", stats)
	}
}

func TestAlertLatencyWeightsAndWrap(test *testing.T) {
	var window latency
	window.recordN(10*time.Microsecond, 99)
	window.recordN(time.Second, 0)
	window.recordN(20*time.Microsecond, 1)
	if stats := window.stats(); stats != (distribution{100, 10, 10, 10, 20}) {
		test.Fatalf("incorrect weighted ranks: %+v", stats)
	}
	window.recordN(50*time.Microsecond, 100000)
	window.recordN(80*time.Microsecond, 41)
	if stats := window.stats(); stats != (distribution{4096, 50, 50, 80, 80}) {
		test.Fatalf("incorrect bounded ranks: %+v", stats)
	}
}
