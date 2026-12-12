package worker

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

const deliveryLevel = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`

func startDelivery(test *testing.T, runtime *Runtime) {
	test.Helper()
	ctx, cancel := context.WithCancel(test.Context())
	runtime.workers.Go(func() { runtime.consume(ctx) })
	test.Cleanup(func() { cancel(); runtime.Wait() })
}

func deliverySQL(test *testing.T, file *repository.File, stmt string) {
	test.Helper()
	if _, err := file.Exec(stmt); err != nil {
		test.Fatal(err)
	}
}

func TestLivePartialFailurePreservesIndependentProgressAndOrder(test *testing.T) {
	for _, target := range []string{"snapshots", "alerts"} {
		test.Run(target, func(test *testing.T) {
			file := openFile(test, "alerts.db")
			core := newCore(test, file)
			id := create(test, core, "owner", deliveryLevel, "BAD", "GOOD")
			deliverySQL(test, file, `CREATE TRIGGER reject BEFORE INSERT ON `+target+` WHEN NEW.symbol='BAD' BEGIN SELECT RAISE(ABORT,'one instrument refused'); END`)
			runtime := &Runtime{Core: core, queue: make(chan received, 16384)}
			stamp := time.Unix(1_750_000_000, 0).UTC()
			push := func(symbol string, price float64) {
				runtime.queue <- received{engine.Tick{Symbol: symbol, Time: stamp, Price: price}, time.Now()}
			}
			push("GOOD", 11)
			push("BAD", 11)
			push("GOOD", 9)
			push("GOOD", 11)
			push("BAD", 9)
			startDelivery(test, runtime)
			await(test, "successful partition", func() bool { return core.Stats().Ticks == 3 && runtime.isolated.Load() == 2 })
			for index := range 8192 {
				if index%16 == 0 {
					push("BAD", float64(11-2*(index/16%2)))
				}
				push("GOOD", 11)
			}
			await(test, "unrelated backlog", func() bool { return core.Stats().Ticks == 8195 && runtime.isolated.Load() == 514 })
			if stats := core.Stats(); stats.Alerts != 2 || stats.Late != 0 || runtime.alertLatency.stats().Count != 2 {
				test.Fatalf("bad partition visible: %+v", stats)
			}
			lateID := create(test, core, "late", deliveryLevel, "BAD")
			push("BAD", 11)
			await(test, "blocked suffix", func() bool { return runtime.isolated.Load() == 515 })
			deliverySQL(test, file, "DROP TRIGGER reject")
			await(test, "idle retry without new traffic", func() bool { return core.Stats().Ticks == 8710 && runtime.isolated.Load() == 0 })
			if stats := core.Stats(); stats.Alerts != 261 || stats.Late != 0 {
				test.Fatalf("bad recovered latch: %+v", stats)
			}
			trace, err := core.Trace("late", lateID, "BAD", 8)
			if err != nil || trace.Observed != 1 || len(trace.Frames) != 1 || !trace.Frames[0].Fired {
				test.Fatalf("retry lost registration boundary: %+v %v", trace, err)
			}
			trace, err = core.Trace("owner", id, "BAD", 256)
			if err != nil || trace.Observed != 515 || len(trace.Frames) != 256 {
				test.Fatalf("missing suffix: %v %+v", err, trace)
			}
			for pos, frame := range trace.Frames {
				if frame.Fired != (pos%2 == 1) || !frame.Time.Equal(stamp) || frame.Price != float64(9+2*(pos%2)) {
					test.Fatalf("wrong FIFO order at %d: %+v", pos, frame)
				}
			}
			restored := newCore(test, file)
			ids := make(map[string]bool)
			for _, user := range []string{"late", "owner"} {
				err := restored.Inbox(test.Context(), user, time.Time{}, 0, func(alert repository.Alert) error {
					if ids[alert.ID] || !alert.Triggered.Equal(stamp) {
						return fmt.Errorf("bad alert %s", alert.ID)
					}
					ids[alert.ID] = true
					return nil
				})
				if err != nil {
					test.Fatal(err)
				}
			}
			if len(ids) != 261 {
				test.Fatalf("restored %d alerts, want 261", len(ids))
			}
		})
	}
}

func TestLiveFailureBackpressureIsBounded(test *testing.T) {
	for _, mode := range []string{"global", "read-only", "saturated"} {
		test.Run(mode, func(test *testing.T) {
			file := openFile(test, "alerts.db")
			core := newCore(test, file)
			create(test, core, "owner", deliveryLevel, "BAD", "GOOD")
			restore := `DROP TRIGGER reject`
			switch mode {
			case "global":
				deliverySQL(test, file, `CREATE TRIGGER reject BEFORE INSERT ON snapshots BEGIN SELECT RAISE(ABORT,'all writes refused'); END`)
			case "read-only":
				file.SetMaxOpenConns(1)
				deliverySQL(test, file, `PRAGMA query_only=ON`)
				restore = `PRAGMA query_only=OFF`
			case "saturated":
				deliverySQL(test, file, `CREATE TRIGGER reject BEFORE INSERT ON snapshots WHEN NEW.symbol='BAD' BEGIN SELECT RAISE(ABORT,'rejected'); END`)
			}
			runtime := &Runtime{Core: core, queue: make(chan received, maxIsolated+1)}
			for index := range cap(runtime.queue) {
				symbol := "BAD"
				if index == maxIsolated || mode != "saturated" && index%2 != 0 {
					symbol = "GOOD"
				}
				runtime.queue <- received{engine.Tick{Symbol: symbol, Price: 11, Time: time.Unix(1_750_000_000, int64(index)).UTC()}, time.Now()}
			}
			close(runtime.queue)
			startDelivery(test, runtime)
			await(test, "confirmed failure", func() bool { return runtime.failures.Load() >= 2 })
			time.Sleep(90 * time.Millisecond)
			if runtime.failures.Load() > 7 || core.Stats().Ticks != 0 || runtime.isolated.Load() > maxIsolated {
				test.Fatal(runtime.Status())
			}
			switch mode {
			case "saturated":
				if runtime.isolated.Load() != maxIsolated || len(runtime.queue) != 1 {
					test.Fatal(runtime.Status())
				}
			case "read-only":
				if runtime.isolated.Load() != 0 {
					test.Fatal("isolated an unconfirmed transaction")
				}
			case "global":
				if len(runtime.queue) != cap(runtime.queue)-liveBatchSize {
					test.Fatal("expanded global failure into more probes")
				}
			}
			deliverySQL(test, file, restore)
			await(test, "durable recovery", func() bool { return core.Stats().Ticks == uint64(cap(runtime.queue)) })
			if core.Stats().Alerts != 2 || core.Stats().Late != 0 || runtime.isolated.Load() != 0 {
				test.Fatal(runtime.Status())
			}
		})
	}
}

func TestRegistrationDuringPendingHistory(test *testing.T) {
	core := newCore(test, openFile(test, "rules.db"))
	old := create(test, core, "original", crossMean, "AAA")
	release := make(chan struct{})
	runtime := consumer(test, core, func(writer http.ResponseWriter, req *http.Request) {
		select {
		case <-release:
			writer.WriteHeader(http.StatusBadRequest)
		case <-req.Context().Done():
		}
	})
	stamp := time.Now().UTC().Truncate(time.Minute).Add(-24 * time.Hour)
	runtime.queue <- received{engine.Tick{Symbol: "AAA", Time: stamp, Price: 9}, time.Now()}
	await(test, "held pre-creation price", func() bool { return runtime.held.Load() == 1 })
	if err := core.Delete("original", old); err != nil {
		test.Fatal(err)
	}
	level := create(test, core, "new", `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":8}}]}`, "AAA")
	create(test, core, "edge", `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, "AAA")
	close(release)
	await(test, "held price committed", func() bool { return core.Stats().Ticks == 1 })
	trace, err := core.Trace("new", level, "AAA", 2)
	if err != nil || trace.Observed != 0 || core.Stats().Alerts != 0 {
		test.Fatalf("pre-creation exposure %+v %v", trace, err)
	}
	runtime.queue <- received{engine.Tick{Symbol: "AAA", Time: stamp, Price: 11}, time.Now()}
	await(test, "first eligible price", func() bool { return core.Stats().Ticks == 2 })
	trace, err = core.Trace("new", level, "AAA", 2)
	if err != nil || len(trace.Frames) != 1 || !trace.Frames[0].Fired || core.Stats().Alerts != 1 {
		test.Fatalf("wrong first eligible edge %+v %v", trace, err)
	}
}
