package worker

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
)

const historyMean = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":20}}`

type historyProbe struct {
	calls   atomic.Int64
	replies chan []byte
}

func (probe *historyProbe) Get(ctx context.Context, _ string, _ url.Values, _ time.Duration) ([]byte, error) {
	probe.calls.Add(1)
	select {
	case body := <-probe.replies:
		return body, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (probe *historyProbe) reply(start time.Time, price int) {
	probe.replies <- fmt.Appendf(nil, `{"values":[{"datetime":%q,"close":%d},{"datetime":%q,"close":%d}]}`,
		start.Format(time.DateTime), price, start.Add(time.Minute).Format(time.DateTime), price)
}

func historyHarness(test *testing.T, core *engine.Engine) (*historyLane, *historyProbe) {
	test.Helper()
	create(test, core, "fast", `{"left":{"price":{}},"op":"gt","right":{"value":5}}`, "GOOD")
	lane := newHistoryLane(test.Context(), &Runtime{Core: core, queue: make(chan received, maxHolding+2)})
	probe := &historyProbe{replies: make(chan []byte, 1)}
	lane.history.API = probe
	test.Cleanup(lane.close)
	return lane, probe
}

func historyItem(symbol string, stamp time.Time, price float64) received {
	return received{tick: engine.Tick{Symbol: symbol, Time: stamp, Price: price}, at: time.Now().Add(20 * time.Second)}
}

func commitHistory(test *testing.T, core *engine.Engine, ticks ...engine.Tick) {
	test.Helper()
	if err := core.ApplyLive(ticks, make([]int, len(ticks))); err != nil {
		test.Fatal(err)
	}
}

func TestHistoryGapWaitsForCommittedPrefix(test *testing.T) {
	for _, mode := range []string{"seeded", "held", "rollback"} {
		test.Run(mode, func(test *testing.T) {
			file := openFile(test, "history.db")
			core := newCore(test, file)
			id := create(test, core, "slow", historyMean, "AAA")
			sub, err := core.Find("slow", id)
			if err != nil {
				test.Fatal(err)
			}
			lane, probe := historyHarness(test, core)
			stamp := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
			first := historyItem("AAA", stamp, 1)
			gap := historyItem("AAA", stamp.Add(3*time.Minute), 2)
			late := historyItem("AAA", stamp.Add(time.Minute), 3)
			lane.runtime.queue <- first
			lane.runtime.queue <- gap
			lane.runtime.queue <- late
			var initialCalls int64
			if mode == "seeded" {
				if err := core.Warm("AAA", sub.Plan.Indicators, []engine.Bar{{Start: stamp.Unix() - 120, Close: 30}, {Start: stamp.Unix() - 60, Close: 30}}); err != nil {
					test.Fatal(err)
				}
			} else {
				if _, ok := lane.next(false); ok || lane.runtime.held.Load() != 3 {
					test.Fatal("expected the entire cold prefix to wait for the first window")
				}
				probe.reply(stamp.Add(-2*time.Minute), 30)
				initialCalls = 1
			}
			if item, ok := lane.next(true); !ok || item != first {
				test.Fatalf("first tick lost: %+v", item)
			}
			if _, ok := lane.next(false); ok || lane.active != 0 || probe.calls.Load() != initialCalls {
				test.Fatal("later gap started before the first tick committed")
			}
			if mode == "rollback" {
				if _, err := file.Exec(`CREATE TRIGGER reject BEFORE INSERT ON snapshots BEGIN SELECT RAISE(ABORT,'pause'); END`); err != nil {
					test.Fatal(err)
				}
				if err := core.ApplyLive([]engine.Tick{first.tick}, []int{0}); err == nil {
					test.Fatal("expected rollback")
				}
				lane.blocked = func(symbol string) bool { return symbol == "AAA" }
				pending, ok := lane.next(true)
				if !ok || pending != gap || lane.active != 0 {
					test.Fatal("gap did not reach the blocked FIFO")
				}
				if _, err := file.Exec(`DROP TRIGGER reject`); err != nil {
					test.Fatal(err)
				}
				lane.replay = []received{pending}
				lane.blocked = nil
			}
			commitHistory(test, core, first.tick)
			lane.runtime.queue <- historyItem("GOOD", stamp, 1)
			hot, ok := lane.next(true)
			if !ok || hot.tick.Symbol != "GOOD" || lane.runtime.held.Load() != 2 {
				test.Fatalf("gap did not retain its suffix: %+v", hot)
			}
			commitHistory(test, core, hot.tick)
			probe.reply(stamp.Add(time.Minute), 10)
			await(test, "second response", func() bool { return len(lane.done) == 1 })
			if len(core.MissingHistory(gap.tick)) == 0 {
				test.Fatal("fetch mutated the engine before the lane handled its result")
			}
			second, ok := lane.next(true)
			last, more := lane.next(false)
			if !ok || !more || second != gap || last != late {
				test.Fatalf("wrong gap order: %+v, %+v", second, last)
			}
			commitHistory(test, core, second.tick, last.tick)
			trace, err := core.Trace("slow", id, "AAA", 2)
			key := sub.Plan.Indicators[0].Key
			if err != nil || len(trace.Frames) != 2 || trace.Frames[0].Values.Current[key] != 30.0 || trace.Frames[1].Values.Current[key] != 10.0 {
				test.Fatalf("wrong seed order: %+v, %v", trace, err)
			}
			if core.Stats().Alerts != 1 || core.Stats().Late != 1 || probe.calls.Load() != initialCalls+1 || lane.runtime.degraded.Load() != 0 {
				test.Fatal(lane.runtime.Status())
			}
		})
	}
}

func TestHistoryGapAfterIsolatedWriteFailure(test *testing.T) {
	file := openFile(test, "alerts.db")
	core := newCore(test, file)
	id := create(test, core, "slow", historyMean, "AAA")
	create(test, core, "fast", `{"left":{"price":{}},"op":"gt","right":{"value":5}}`, "GOOD")
	sub, err := core.Find("slow", id)
	if err != nil {
		test.Fatal(err)
	}
	stamp := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
	if err := core.Warm("AAA", sub.Plan.Indicators, []engine.Bar{{Start: stamp.Unix() - 120, Close: 30}, {Start: stamp.Unix() - 60, Close: 30}}); err != nil {
		test.Fatal(err)
	}
	if _, err := file.Exec(`CREATE TRIGGER reject BEFORE INSERT ON snapshots WHEN NEW.symbol='AAA' AND json_extract(CAST(NEW.body AS TEXT),'$.seq')>0 BEGIN SELECT RAISE(ABORT,'pause'); END`); err != nil {
		test.Fatal(err)
	}
	runtime := consumer(test, core, func(writer http.ResponseWriter, request *http.Request) {
		if core.Stats().Ticks != 2 || request.URL.Query().Get("symbol") != "AAA" {
			test.Error("history request overtook the failed prefix")
		}
		_, _ = fmt.Fprintf(writer, `{"values":[{"datetime":%q,"close":10},{"datetime":%q,"close":10}]}`,
			stamp.Add(time.Minute).Format(time.DateTime), stamp.Add(2*time.Minute).Format(time.DateTime))
	})
	runtime.queue <- historyItem("AAA", stamp, 1)
	runtime.queue <- historyItem("AAA", stamp.Add(3*time.Minute), 2)
	runtime.queue <- historyItem("GOOD", stamp, 1)
	await(test, "independent progress", func() bool { return runtime.failures.Load() > 0 && core.Stats().Ticks == 1 })
	if _, err := file.Exec(`DROP TRIGGER reject`); err != nil {
		test.Fatal(err)
	}
	await(test, "replayed history gap", func() bool { return core.Stats().Ticks == 3 })
	trace, err := core.Trace("slow", id, "AAA", 2)
	key := sub.Plan.Indicators[0].Key
	if err != nil || len(trace.Frames) != 2 || trace.Frames[0].Values.Current[key] != 30.0 || trace.Frames[1].Values.Current[key] != 10.0 {
		test.Fatalf("wrong seed order after retry: %+v, %v", trace, err)
	}
	if core.Stats().Alerts != 1 || core.Stats().Late != 0 || runtime.REST.Stats().Requests != 1 || runtime.degraded.Load() != 0 {
		test.Fatal(runtime.Status())
	}
}

func TestHistoryPartialResponseDoesNotSplitContiguousTicks(test *testing.T) {
	core := newCore(test, openFile(test, "history.db"))
	create(test, core, "slow", historyMean, "AAA")
	lane, probe := historyHarness(test, core)
	stamp := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	for index := range 512 {
		lane.runtime.queue <- historyItem("AAA", stamp.Add(time.Duration(index/8)*time.Minute), float64(index+1))
	}
	if _, ok := lane.next(false); ok || lane.runtime.held.Load() != 512 {
		test.Fatal("expected a cold batch")
	}
	probe.reply(stamp.Add(-10*time.Minute), 10)
	batch := make([]engine.Tick, 512)
	for index := range batch {
		item, ok := lane.next(index == 0)
		if !ok || item.tick.Price != float64(index+1) {
			test.Fatalf("unnecessary boundary or reordering at %d: %+v", index, item)
		}
		batch[index] = item.tick
	}
	commitHistory(test, core, batch...)
	wake := make(chan time.Time, 1)
	wake <- time.Now()
	lane.wake = wake
	if _, ok := lane.next(true); ok || len(wake) != 0 || lane.queue == nil || probe.calls.Load() != 1 || core.Stats().Commits != 1 {
		test.Fatal("partial response retried the same gap or lost an idle retry wakeup")
	}
}

func TestHistoryHoldingCeilingReleasesFIFO(test *testing.T) {
	for _, completed := range []bool{false, true} {
		test.Run(fmt.Sprintf("completed=%t", completed), func(test *testing.T) {
			core := newCore(test, openFile(test, "history.db"))
			create(test, core, "slow", historyMean, "AAA")
			lane, probe := historyHarness(test, core)
			stamp := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
			lane.runtime.queue <- historyItem("AAA", stamp, 1)
			if _, ok := lane.next(false); ok {
				test.Fatal("unexpected cold tick")
			}
			await(test, "cold request", func() bool { return probe.calls.Load() == 1 })
			var stale *historyFlight
			if completed {
				probe.reply(stamp.Add(-2*time.Minute), 30)
				stale = <-lane.done
			}
			for price := 2; price <= maxHolding+1; price++ {
				lane.runtime.queue <- historyItem("AAA", stamp, float64(price))
			}
			lane.runtime.queue <- historyItem("GOOD", stamp, 9)
			batch := make([]engine.Tick, 0, 512)
			for expected := 1; expected <= maxHolding+2; expected++ {
				item, ok := lane.next(len(batch) == 0)
				if !ok || expected <= maxHolding+1 && item.tick.Price != float64(expected) || expected == maxHolding+2 && item.tick.Symbol != "GOOD" {
					test.Fatalf("lost order at %d: %+v", expected, item)
				}
				batch = append(batch, item.tick)
				if len(batch) == cap(batch) || expected == maxHolding+2 {
					commitHistory(test, core, batch...)
					batch = batch[:0]
				}
			}
			if core.Stats().Alerts != 1 || core.Stats().Late != 0 || lane.runtime.held.Load() != 0 || lane.runtime.degraded.Load() != 1 || probe.calls.Load() != 1 {
				test.Fatal(lane.runtime.Status())
			}
			if completed {
				delete(lane.retry, "AAA")
				lane.runtime.queue <- historyItem("AAA", stamp, 1)
				lane.runtime.queue <- historyItem("GOOD", stamp, 1)
				if item, ok := lane.next(true); !ok || item.tick.Symbol != "GOOD" || lane.active != 2 {
					test.Fatal("lost the outstanding completion or the new flight")
				}
				lane.done <- stale
				if _, ok := lane.next(false); ok || lane.active != 1 || lane.runtime.held.Load() != 1 || len(core.Demand().Cold["AAA"]) == 0 || lane.runtime.degraded.Load() != 1 {
					test.Fatal("stale completion published a seed or drained its replacement")
				}
			}
		})
	}
}

func TestHistoryPrimingCeilingAdmitsHotTicks(test *testing.T) {
	core := newCore(test, openFile(test, "history.db"))
	symbols := make([]string, maxPriming+1)
	for index := range symbols {
		symbols[index] = fmt.Sprintf("COLD%d", index)
	}
	create(test, core, "slow", historyMean, symbols...)
	lane, probe := historyHarness(test, core)
	stamp := time.Now().UTC()
	for _, symbol := range symbols[:maxPriming] {
		lane.runtime.queue <- historyItem(symbol, stamp, 1)
	}
	if _, ok := lane.next(false); ok || lane.active != maxPriming || lane.runtime.held.Load() != maxPriming {
		test.Fatal("expected one outstanding request per cold symbol")
	}
	await(test, "all priming slots occupied", func() bool { return probe.calls.Load() == maxPriming })
	overflow := symbols[maxPriming]
	items := []received{historyItem(overflow, stamp, 2), historyItem(overflow, stamp, 3), historyItem("GOOD", stamp, 9)}
	for _, item := range items {
		lane.runtime.queue <- item
	}
	for index, expected := range items {
		if item, ok := lane.next(index == 0); !ok || item != expected {
			test.Fatalf("blocked or reordered: %+v, want %+v", item, expected)
		}
	}
	commitHistory(test, core, items[0].tick, items[1].tick, items[2].tick)
	if core.Stats().Alerts != 1 || core.Stats().Ticks != 3 || lane.runtime.degraded.Load() != 1 || lane.active != maxPriming || probe.calls.Load() != maxPriming {
		test.Fatal(lane.runtime.Status())
	}
}
