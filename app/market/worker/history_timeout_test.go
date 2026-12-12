package worker

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market"
)

func TestHistoryFailureKeepsVerifiedSparseInterval(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	const symbol = "AAA"
	create(test, core, "minute", crossMean, symbol)
	create(test, core, "five", strings.Replace(crossMean, "1min", "5min", 1), symbol)
	start := time.Now().UTC().Truncate(5 * time.Minute).Add(-72 * time.Hour)
	if err := core.Warm(symbol, core.Demand().Cold[symbol], []engine.Bar{{Start: start.Unix() - 600, Close: 10}, {Start: start.Unix() - 300, Close: 10}}); err != nil {
		test.Fatal(err)
	}
	commitHistory(test, core, engine.Tick{Symbol: symbol, Time: start, Price: 10})
	runtime := consumer(test, core, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("interval") == "1min" {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprintf(writer, `{"values":[{"datetime":%q,"close":900}]}`, start.Format(time.DateTime))
	})
	runtime.queue <- received{tick: engine.Tick{Symbol: symbol, Time: start.Add(48 * time.Hour), Price: 15}, at: time.Now()}
	await(test, "sparse session", func() bool { return core.Stats().Ticks == 2 })
	cold := core.Demand().Cold[symbol]
	if len(cold) != 1 || cold[0].Interval != "1min" || core.Stats().Alerts != 1 || runtime.degraded.Load() != 1 {
		test.Fatalf("failed interval affected verified sparse session: %+v, %+v", cold, runtime.Status())
	}
}

func TestHistoryTimeoutDoesNotCrossStaleMean(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	const symbol = "BTC/USD"
	id := create(test, core, "cross", crossMean, symbol)
	create(test, core, "price", `{"left":{"price":{}},"op":"gt","right":{"value":12}}`, symbol, "GOOD")
	sub, err := core.Find("cross", id)
	if err != nil {
		test.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
	if err := core.Warm(symbol, sub.Plan.Indicators, []engine.Bar{{Start: start.Unix() - 120, Close: 10}, {Start: start.Unix() - 60, Close: 10}}); err != nil {
		test.Fatal(err)
	}
	commitHistory(test, core, engine.Tick{Symbol: symbol, Time: start, Price: 10})
	var requests atomic.Int32
	runtime := consumer(test, core, func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1) == 1 {
			<-request.Context().Done()
			return
		}
		_, _ = fmt.Fprintf(writer, `{"values":[{"datetime":%q,"close":20},{"datetime":%q,"close":20}]}`,
			start.Add(time.Minute).Format(time.DateTime), start.Add(2*time.Minute).Format(time.DateTime))
	})
	resumed := start.Add(3 * time.Minute)
	runtime.queue <- received{tick: engine.Tick{Symbol: symbol, Time: resumed, Price: 15}, at: time.Now()}
	runtime.queue <- received{tick: engine.Tick{Symbol: "GOOD", Time: resumed, Price: 15}, at: time.Now()}
	await(test, "other symbol during history request", func() bool { return core.Stats().Ticks == 2 && requests.Load() == 1 })
	await(test, "deadline fallback", func() bool { return core.Stats().Ticks == 3 })
	key := sub.Plan.Indicators[0].Key
	trace, err := core.Trace("cross", id, symbol, 2)
	if err != nil || len(trace.Frames) != 2 || trace.Frames[0].Values.Current[key] != 10.0 || trace.Frames[1].Fired || trace.Frames[1].Values.Current[key] != nil {
		test.Fatalf("timeout used stale SMA: %+v, %v", trace.Frames, err)
	}
	if core.Stats().Alerts != 2 || runtime.degraded.Load() != 1 || runtime.held.Load() != 0 || len(core.MissingHistory(trace.Frames[1].Tick)["1min"]) != 1 {
		test.Fatalf("lost price alert or repair demand: %+v", runtime.Status())
	}
	bars, err := (market.History{API: runtime.REST}).Warmup(test.Context(), symbol, "1min", 2)
	if err != nil {
		test.Fatal(err)
	}
	if err := core.Warm(symbol, sub.Plan.Indicators, bars); err != nil {
		test.Fatal(err)
	}
	runtime.queue <- received{tick: engine.Tick{Symbol: symbol, Time: resumed.Add(time.Second), Price: 21}, at: time.Now()}
	await(test, "real crossing after repair", func() bool { return core.Stats().Ticks == 4 })
	trace, err = core.Trace("cross", id, symbol, 3)
	if err != nil || len(trace.Frames) != 3 || !trace.Frames[2].Fired || trace.Frames[2].Values.Previous[key] != 20.0 || trace.Frames[2].Values.Current[key] != 20.0 || core.Stats().Alerts != 3 || requests.Load() != 2 {
		test.Fatalf("unexpected repair: %+v, %v", trace.Frames, err)
	}
}
