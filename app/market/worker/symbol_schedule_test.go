package worker

import (
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market"
)

func addDailyInputs(test *testing.T, core *engine.Engine, count int, symbols ...string) {
	test.Helper()
	for index := range count {
		condition := fmt.Sprintf(`{"left":{"field":"statistics.metric%d"},"op":"gt","right":{"value":0}}`, index)
		create(test, core, fmt.Sprint(index), condition, symbols...)
	}
}

func TestScheduleInterleavesBusySymbolsAcrossRefreshes(test *testing.T) {
	core := newCore(test, openFile(test, "rules.db"))
	addDailyInputs(test, core, 5, "AAA", "BBB", "CCC", "EVAL:NEVER")
	jobs := newSchedule(core, market.History{}, new(atomic.Uint64))
	now := time.Now().UTC()
	jobs.refresh(core.Demand(), now)
	if len(jobs.pending)+jobs.deferred != 15 {
		test.Fatal("the backlog must include every due group except evaluation symbols")
	}
	var running []*job
	dispatch := func(want ...string) {
		test.Helper()
		var symbols []string
		for len(jobs.pending) > 0 {
			head := jobs.pending[0]
			if jobs.active[head.key] {
				test.Fatal("duplicate active input group")
			}
			symbols = append(symbols, head.key.symbol)
			running = append(running, head)
			jobs.dispatched(head)
		}
		if !slices.Equal(symbols, want) {
			test.Fatalf("expected dispatch order %v, got %v", want, symbols)
		}
	}
	dispatch("AAA", "BBB", "CCC", "AAA", "BBB", "CCC")
	jobs.refresh(core.Demand(), now)
	dispatch()
	for len(running) > 0 {
		completed := running[0]
		running = running[1:]
		if _, duplicate := jobs.progress[completed.key]; duplicate {
			test.Fatal("input group completed twice")
		}
		jobs.complete(completed, now)
		if len(jobs.pending) > 0 {
			dispatch(completed.key.symbol)
		}
	}
	if len(jobs.progress) != 15 || len(jobs.active) != 0 || jobs.deferred != 0 {
		test.Fatalf("lost input groups: %d completed, %d active", len(jobs.progress), len(jobs.active))
	}
	jobs.refresh(core.Demand(), now)
	dispatch()
	jobs.refresh(core.Demand(), now.Add(time.Hour))
	dispatch("AAA", "BBB", "CCC", "AAA", "BBB", "CCC")
	jobs.refresh(engine.Demand{}, now.Add(time.Hour))
	for _, entry := range running {
		jobs.complete(entry, now.Add(time.Hour))
	}
	dispatch()
	if jobs.deferred != 0 {
		test.Fatal("removed subscriptions stayed in the backlog")
	}
}

func TestStalledDailySymbolLeavesRoomForNewDemand(test *testing.T) {
	core := newCore(test, openFile(test, "rules.db"))
	addDailyInputs(test, core, 6, "AAA")
	release := make(chan struct{})
	runtime := startWorkers(test, core, func(writer http.ResponseWriter, req *http.Request) {
		symbol := req.URL.Query().Get("symbol")
		if symbol == "AAA" {
			select {
			case <-release:
			case <-req.Context().Done():
				return
			}
		}
		switch req.URL.Path {
		case "/press_releases":
			_, _ = fmt.Fprintf(writer, `{"press_releases":[{"id":"1","title":"Results","datetime":%q}]}`, time.Now().UTC().Format(time.DateTime))
		case "/time_series":
			_, _ = fmt.Fprint(writer, `{"values":[{"datetime":"2025-01-02","close":10}]}`)
		case "/statistics":
			_, _ = fmt.Fprint(writer, `{"ok":1}`)
		default:
			test.Errorf("unexpected endpoint: %s", req.URL.Path)
		}
	})
	await(test, "stalled price lookup", func() bool { return runtime.REST.Stats().Coalesced > 0 })
	create(test, core, "daily", `{"left":{"field":"statistics.ok"},"op":"gt","right":{"value":0}}`, "YYY")
	create(test, core, "news", `{"news":{}}`, "ZZZ")
	await(test, "unrelated daily and news delivery", func() bool {
		return core.Stats().Alerts == 2 && runtime.active.Load() == 2
	})
	if stats := runtime.REST.Stats(); stats.Active != 1 || stats.Coalesced != 1 {
		test.Fatalf("too many jobs waiting on a single flight: %+v", stats)
	}
	close(release)
	await(test, "all input groups completed", func() bool { return runtime.active.Load() == 0 && runtime.pending.Load() == 0 })
	if runtime.failures.Load() != 0 || core.Stats().Alerts != 2 {
		test.Fatal(runtime.Status())
	}
}
