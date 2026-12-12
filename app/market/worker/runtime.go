package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/market/stream"
)

type Runtime struct {
	Fixture                    bool
	Demo                       bool
	Core                       *engine.Engine
	REST                       *gateway.Client
	Socket                     *stream.Client
	queue                      chan received
	age, durable, alertLatency latency
	high                       atomic.Int64
	failures                   atomic.Uint64
	isolated                   atomic.Int64
	oldest                     atomic.Int64
	pending                    atomic.Int64
	active                     atomic.Int64
	held                       atomic.Int64
	degraded                   atomic.Uint64
	workers                    sync.WaitGroup
}

type received struct {
	tick engine.Tick
	at   time.Time
}

func (runtime *Runtime) Start(ctx context.Context) {
	runtime.queue = make(chan received, 8192)
	if runtime.Socket != nil {
		drain := runtime.startConsumer(ctx, 5*time.Second)
		runtime.workers.Go(func() {
			defer drain()
			runtime.Socket.Run(ctx, func(symbol string, stamp time.Time, price float64) error {
				now := time.Now()
				runtime.age.record(now.Sub(stamp))
				select {
				case runtime.queue <- received{engine.Tick{Symbol: symbol, Time: stamp, Price: price}, now}:
					if depth := int64(len(runtime.queue)); depth > runtime.high.Load() {
						runtime.high.Store(depth)
					}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		})
	}
	if runtime.Socket != nil || runtime.REST != nil {
		runtime.workers.Go(func() { runtime.schedule(ctx) })
	}
}

func (runtime *Runtime) startConsumer(ctx context.Context, grace time.Duration) func() {
	live, stop := context.WithCancel(context.WithoutCancel(ctx))
	runtime.workers.Go(func() {
		defer stop()
		runtime.consume(live)
	})
	return func() {
		close(runtime.queue)
		select {
		case <-live.Done():
		case <-time.After(grace):
			stop()
		}
	}
}

func (runtime *Runtime) Wait() { runtime.workers.Wait() }

func (runtime *Runtime) Status() any {
	status := struct {
		engine.Stats
		Mode          string        `json:"mode"`
		Demo          bool          `json:"demo,omitempty"`
		Stream        stream.Stats  `json:"stream"`
		Credits       gateway.Stats `json:"credits"`
		Queue         int           `json:"queue"`
		High          int64         `json:"queue_high_water"`
		Failures      uint64        `json:"worker_errors"`
		Isolated      int64         `json:"isolated_live_ticks"`
		Oldest        int64         `json:"isolated_oldest_ms"`
		Pending       int64         `json:"pending_jobs"`
		Active        int64         `json:"active_jobs"`
		Held          int64         `json:"waiting_for_history"`
		Degraded      uint64        `json:"history_fallbacks"`
		Age           distribution  `json:"event_to_ingress_us"`
		Durable       distribution  `json:"ingress_to_commit_us"`
		AlertsLatency distribution  `json:"alert_ingress_to_commit_us"`
	}{Stats: runtime.Core.Stats(), Mode: "offline", Queue: len(runtime.queue), High: runtime.high.Load(), Failures: runtime.failures.Load()}
	status.Age, status.Durable = runtime.age.stats(), runtime.durable.stats()
	status.Demo = runtime.Demo
	status.AlertsLatency = runtime.alertLatency.stats()
	status.Pending, status.Active = runtime.pending.Load(), runtime.active.Load()
	status.Held, status.Degraded = runtime.held.Load(), runtime.degraded.Load()
	status.Isolated = runtime.isolated.Load()
	if since := runtime.oldest.Load(); status.Isolated > 0 && since > 0 {
		status.Oldest = max(0, time.Now().UnixMilli()-since)
	}
	if runtime.Socket != nil {
		status.Stream = runtime.Socket.Stats()
		status.Mode = "live"
	}
	if runtime.REST != nil {
		status.Credits = runtime.REST.Stats()
	}
	if runtime.Fixture && (runtime.REST != nil || runtime.Socket != nil) {
		status.Mode = "fixture"
	}
	return status
}

func (runtime *Runtime) schedule(ctx context.Context) {
	refresh := time.NewTicker(15 * time.Second)
	defer refresh.Stop()
	history := market.History{API: runtime.REST}
	jobs := newSchedule(runtime.Core, history, &runtime.failures)
	warmups := make(chan *job)
	var pool sync.WaitGroup
	defer pool.Wait()
	if runtime.REST != nil {
		for range 6 {
			pool.Go(func() { jobs.run(ctx, jobs.work) })
		}
		for range 2 {
			pool.Go(func() { jobs.run(ctx, warmups) })
		}
	}
	update := func() {
		demand := runtime.Core.Demand()
		if runtime.Socket != nil {
			runtime.Socket.SetSymbols(demand.Symbols)
		}
		if runtime.REST != nil {
			jobs.refresh(demand, time.Now().UTC())
		}
	}
	update()
	var reconcile <-chan time.Time
	for {
		runtime.pending.Store(int64(len(jobs.pending) + jobs.deferred))
		runtime.active.Store(int64(len(jobs.active)))
		var next, priority chan<- *job
		var head *job
		if len(jobs.pending) > 0 {
			next = jobs.work
			head = jobs.pending[0]
			if len(head.specs) > 0 {
				priority = warmups
			}
		}
		select {
		case <-ctx.Done():
			return
		case priority <- head:
			jobs.dispatched(head)
		case next <- head:
			jobs.dispatched(head)
		case result := <-jobs.done:
			jobs.complete(result, time.Now().UTC())
		case <-refresh.C:
			update()
		case <-reconcile:
			reconcile = nil
			update()
		case <-runtime.Core.Changed():
			if reconcile == nil {
				reconcile = time.After(60 * time.Millisecond)
			}
		}
	}
}
