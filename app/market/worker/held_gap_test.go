package worker

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
)

func TestHeldAndSequentialTicksRepairTheSameGap(test *testing.T) {
	for _, held := range []bool{false, true} {
		test.Run(fmt.Sprintf("held=%v", held), func(test *testing.T) {
			core := newCore(test, openFile(test, "rules.db"))
			const condition = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":20}}`
			id := create(test, core, "user", condition, "BTC/USD")
			sub, err := core.Find("user", id)
			if err != nil {
				test.Fatal(err)
			}
			first := time.Now().UTC().Truncate(time.Minute).Add(-4 * time.Minute)
			release := make(chan struct{})
			runtime := consumer(test, core, func(writer http.ResponseWriter, req *http.Request) {
				select {
				case <-release:
				case <-req.Context().Done():
					return
				}
				_, _ = fmt.Fprint(writer, `{"values":[`)
				for index, price := range []int{10, 10, 900, 30, 30, 900} {
					if index > 0 {
						_, _ = fmt.Fprint(writer, ",")
					}
					stamp := first.Add(time.Duration(index-2) * time.Minute)
					_, _ = fmt.Fprintf(writer, `{"datetime":%q,"close":%d}`, stamp.Format(time.DateTime), price)
				}
				_, _ = fmt.Fprint(writer, `]}`)
			})
			send := func(offset time.Duration) {
				runtime.queue <- received{tick: engine.Tick{Symbol: "BTC/USD", Time: first.Add(offset), Price: 10}, at: time.Now()}
			}
			send(0)
			if held {
				send(3 * time.Minute)
				await(test, "both ticks held", func() bool { return runtime.held.Load() == 2 })
				close(release)
			} else {
				close(release)
				await(test, "first commit", func() bool { return core.Stats().Ticks == 1 })
				send(3 * time.Minute)
			}
			await(test, "second commit", func() bool { return core.Stats().Ticks == 2 })
			trace, err := core.Trace("user", id, "BTC/USD", 2)
			if err != nil || len(trace.Frames) != 2 {
				test.Fatalf("missing live trace: %+v, %v", trace, err)
			}
			key := sub.Plan.Indicators[0].Key
			if trace.Frames[0].Values.Current[key] != 10.0 || trace.Frames[0].Fired || trace.Frames[1].Values.Current[key] != 30.0 || !trace.Frames[1].Fired {
				test.Fatalf("wrong closed candles: %+v", trace.Frames)
			}
			if core.Stats().Alerts != 1 || core.Stats().Late != 0 || runtime.degraded.Load() != 0 || runtime.REST.Stats().Requests != 1 {
				test.Fatal(runtime.Status())
			}
		})
	}
}
