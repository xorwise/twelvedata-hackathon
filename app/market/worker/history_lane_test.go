package worker

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
)

func consumer(test *testing.T, core *engine.Engine, handle http.HandlerFunc) *Runtime {
	test.Helper()
	server := httptest.NewServer(handle)
	test.Cleanup(server.Close)
	client, err := gateway.New(openFile(test, "history.db").DB, server.URL, "", 610)
	if err != nil {
		test.Fatal(err)
	}
	runtime := &Runtime{Core: core, REST: client, queue: make(chan received, 64)}
	runtime.workers.Go(func() { runtime.consume(test.Context()) })
	test.Cleanup(func() { close(runtime.queue); runtime.Wait() })
	return runtime
}

const crossMean = `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":2}}}`

func TestHistoryLaneIsolatesColdSymbols(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	id := create(test, core, "slow", crossMean, "BTC/USD")
	create(test, core, "fast", `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, "EUR/USD")
	stamp := time.Now().UTC().Truncate(time.Minute)
	release := make(chan struct{})
	runtime := consumer(test, core, func(writer http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/time_series" || req.URL.Query().Get("symbol") != "BTC/USD" {
			test.Error("wrong warm-up target")
		}
		select {
		case <-release:
		case <-req.Context().Done():
			return
		}
		_, _ = fmt.Fprintf(writer, `{"values":[{"datetime":%q,"close":10},{"datetime":%q,"close":10}]}`,
			stamp.Add(-time.Minute).Format(time.DateTime), stamp.Add(-2*time.Minute).Format(time.DateTime))
	})
	for _, price := range []float64{9, 11, 11} {
		runtime.queue <- received{engine.Tick{Symbol: "BTC/USD", Time: stamp, Price: price}, time.Now()}
	}
	runtime.queue <- received{engine.Tick{Symbol: "EUR/USD", Time: stamp, Price: 2}, time.Now()}
	await(test, "unrelated price commit", func() bool { return core.Stats().Ticks > 0 })
	if core.Stats().Ticks != 1 || core.Stats().Alerts != 1 || runtime.held.Load() != 3 {
		test.Fatalf("history blocked unrelated symbols or was bypassed: %+v", runtime.Status())
	}
	close(release)
	await(test, "released indicator decisions", func() bool { return core.Stats().Ticks == 4 })
	trace, err := core.Trace("slow", id, "BTC/USD", 3)
	if err != nil || len(trace.Frames) != 3 || trace.Frames[0].Fired || !trace.Frames[1].Fired || trace.Frames[2].Fired || core.Stats().Alerts != 2 {
		test.Fatalf("ordered cold crossing lost: %+v %v", trace, err)
	}
	if runtime.held.Load() != 0 || runtime.degraded.Load() != 0 || runtime.REST.Stats().Requests != 1 {
		test.Fatal(runtime.Status())
	}
}

func TestHistoryFailureFallsBackWithoutRetryStorm(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	create(test, core, "trader", crossMean, "BTC/USD")
	var calls atomic.Int32
	runtime := consumer(test, core, func(writer http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		writer.WriteHeader(http.StatusBadRequest)
	})
	for index := range 3 {
		runtime.queue <- received{engine.Tick{Symbol: "BTC/USD", Time: time.Now().UTC(), Price: 9}, time.Now()}
		await(test, "continued processing", func() bool { return core.Stats().Ticks == uint64(index+1) })
	}
	if runtime.degraded.Load() != 1 || calls.Load() != 1 || runtime.held.Load() != 0 {
		test.Fatal(runtime.Status())
	}
}
