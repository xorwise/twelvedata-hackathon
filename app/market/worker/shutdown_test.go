package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/market/stream"
)

func admit(runtime *Runtime, symbol string, prices ...float64) {
	for _, price := range prices {
		runtime.queue <- received{engine.Tick{Symbol: symbol, Price: price, Time: time.Unix(1_750_000_000, 0).UTC()}, time.Now()}
	}
}

func startDrainTest(test *testing.T, runtime *Runtime, grace time.Duration) func() {
	test.Helper()
	ctx, cancel := context.WithCancel(test.Context())
	drain := runtime.startConsumer(ctx, grace)
	stop := sync.OnceFunc(func() { cancel(); runtime.workers.Go(drain) })
	test.Cleanup(func() { stop(); runtime.Wait() })
	return stop
}

func waitDrained(test *testing.T, runtime *Runtime) {
	test.Helper()
	done := make(chan struct{})
	go func() { runtime.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		test.Fatal("shutdown did not finish promptly")
	}
}

func TestRuntimeShutdownDrainsAdmittedTicks(test *testing.T) {
	file := openFile(test, "alerts.db")
	core := newCore(test, file)
	create(test, core, "owner", deliveryLevel, "AAA")
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	socket, err := stream.New("ws"+strings.TrimPrefix(server.URL, "http"), "")
	if err != nil {
		test.Fatal(err)
	}
	runtime := &Runtime{Core: core, Socket: socket}
	ctx, cancel := context.WithCancel(test.Context())
	runtime.Start(ctx)
	defer func() { cancel(); runtime.Wait() }()
	file.SetMaxOpenConns(1)
	gate, err := file.Conn(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = gate.Close() }()
	before := file.Stats().WaitCount
	admit(runtime, "AAA", 11)
	await(test, "blocked first commit", func() bool { return file.Stats().WaitCount > before })
	admit(runtime, "AAA", 9, 11)
	cancel()
	if err := gate.Close(); err != nil {
		test.Fatal(err)
	}
	waitDrained(test, runtime)
	var alerts int
	err = newCore(test, file).Inbox(test.Context(), "owner", time.Time{}, 0, func(repository.Alert) error { alerts++; return nil })
	if err != nil || alerts != 2 || core.Stats().Ticks != 3 || len(runtime.queue) != 0 {
		test.Fatalf("restored alerts=%d, error=%v, status=%+v", alerts, err, runtime.Status())
	}
}

func TestLiveShutdownAllowsHistoryDeadline(test *testing.T) {
	core := newCore(test, openFile(test, "alerts.db"))
	create(test, core, "cold", historyMean, "COLD")
	create(test, core, "hot", deliveryLevel, "HOT")
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) { <-req.Context().Done() }))
	test.Cleanup(server.Close)
	client, err := gateway.New(openFile(test, "cache.db").DB, server.URL, "", 610)
	if err != nil {
		test.Fatal(err)
	}
	runtime := &Runtime{Core: core, REST: client, queue: make(chan received, 4)}
	stop := startDrainTest(test, runtime, 3*time.Second)
	admit(runtime, "COLD", 9, 11, 9)
	admit(runtime, "HOT", 11)
	await(test, "cold backlog and hot commit", func() bool { return runtime.held.Load() == 3 && core.Stats().Ticks == 1 })
	stop()
	waitDrained(test, runtime)
	if core.Stats().Ticks != 4 || runtime.degraded.Load() != 1 || runtime.held.Load() != 0 {
		test.Fatal(runtime.Status())
	}
}

func TestLiveShutdownRetriesIsolatedPrefixAndSuffix(test *testing.T) {
	file := openFile(test, "alerts.db")
	core := newCore(test, file)
	create(test, core, "owner", deliveryLevel, "BAD", "GOOD")
	deliverySQL(test, file, `CREATE TRIGGER reject BEFORE INSERT ON snapshots WHEN NEW.symbol='BAD' BEGIN SELECT RAISE(ABORT,'pause'); END`)
	runtime := &Runtime{Core: core, queue: make(chan received, 4)}
	stop := startDrainTest(test, runtime, 3*time.Second)
	admit(runtime, "BAD", 11)
	await(test, "isolated prefix", func() bool { return runtime.isolated.Load() == 1 })
	admit(runtime, "BAD", 9, 11)
	admit(runtime, "GOOD", 11)
	await(test, "isolated suffix", func() bool { return runtime.isolated.Load() == 3 && core.Stats().Ticks == 1 })
	stop()
	failures := runtime.failures.Load()
	await(test, "retry during shutdown", func() bool { return runtime.failures.Load() > failures })
	deliverySQL(test, file, "DROP TRIGGER reject")
	waitDrained(test, runtime)
	if core.Stats().Ticks != 4 || core.Stats().Alerts != 3 || runtime.isolated.Load() != 0 {
		test.Fatal(runtime.Status())
	}
}

func TestLiveShutdownBoundsRetriesAndReportsUnresolved(test *testing.T) {
	for _, mode := range []string{"read-only", "isolated", "fault"} {
		test.Run(mode, func(test *testing.T) {
			file := openFile(test, "alerts.db")
			core := newCore(test, file)
			create(test, core, "owner", deliveryLevel, "BAD", "GOOD")
			runtime := &Runtime{Core: core, queue: make(chan received, liveBatchSize+2)}
			unresolved := cap(runtime.queue)
			switch mode {
			case "read-only":
				file.SetMaxOpenConns(1)
				deliverySQL(test, file, "PRAGMA query_only=ON")
			case "isolated":
				deliverySQL(test, file, `CREATE TRIGGER reject BEFORE INSERT ON snapshots WHEN NEW.symbol='BAD' BEGIN SELECT RAISE(ABORT,'pause'); END`)
				unresolved--
			case "fault":
				create(test, core, "cold", historyMean, "COLD")
				deliverySQL(test, file, `CREATE TABLE blocked(id TEXT REFERENCES rules(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER reject AFTER INSERT ON snapshots BEGIN INSERT INTO blocked VALUES('absent'); END`)
				bars := []engine.Bar{{Start: 60, Close: 10}, {Start: 120, Close: 10}}
				if err := core.Warm("COLD", core.Demand().Cold["COLD"], bars); !errors.Is(err, repository.ErrCommit) {
					test.Fatalf("expected an unconfirmed transaction, got %v", err)
				}
			}
			for range liveBatchSize + 1 {
				admit(runtime, "BAD", 11)
			}
			admit(runtime, "GOOD", 11)
			var logs strings.Builder
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			test.Cleanup(func() { slog.SetDefault(previous) })
			stop := startDrainTest(test, runtime, 100*time.Millisecond)
			await(test, "failed commit", func() bool { return runtime.failures.Load() > 0 })
			if mode == "fault" {
				select {
				case err := <-core.Fault():
					if !errors.Is(err, repository.ErrCommit) {
						test.Fatalf("unexpected supervisor fault: %v", err)
					}
				default:
					test.Fatal("consumer stole the supervisor fault")
				}
			}
			stop()
			waitDrained(test, runtime)
			want := fmt.Sprintf("unresolved_ticks=%d\n", unresolved)
			if runtime.failures.Load() < 2 || !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), want) {
				test.Fatalf("expected bounded retries and %s, got %s", want, logs.String())
			}
		})
	}
}
