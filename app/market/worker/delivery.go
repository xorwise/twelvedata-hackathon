package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

const (
	liveBatchSize = 512
	maxIsolated   = 8192
	initialDelay  = 25 * time.Millisecond
	maxDelay      = 2 * time.Second
)

type liveBatch struct {
	ticks    [liveBatchSize]engine.Tick
	arrivals [liveBatchSize]time.Time
	counts   [liveBatchSize]int
	size     int
}

func (batch *liveBatch) push(item received) {
	batch.ticks[batch.size], batch.arrivals[batch.size] = item.tick, item.at
	batch.size++
}

func (batch *liveBatch) deliver(lane *historyLane) error {
	runtime := lane.runtime
	err := runtime.Core.ApplyReceived(batch.ticks[:batch.size], batch.arrivals[:batch.size], batch.counts[:batch.size])
	if err != nil {
		runtime.failures.Add(1)
		slog.Error("live commit failed", "batch", batch.size, "error", err)
		return err
	}
	lane.unacked -= batch.size
	now := time.Now()
	for pos, at := range batch.arrivals[:batch.size] {
		elapsed := now.Sub(at)
		runtime.alertLatency.recordN(elapsed, batch.counts[pos])
		runtime.durable.record(elapsed)
	}
	return nil
}

type isolation struct {
	symbol string
	items  []received
	prefix int
	due    time.Time
	delay  time.Duration
}

func (pending *isolation) blocked(symbol string) bool { return symbol == pending.symbol }

func (pending *isolation) schedule(lane *historyLane) {
	pending.delay = min(maxDelay, max(initialDelay, 2*pending.delay))
	pending.due = time.Now().Add(pending.delay)
	lane.wake = time.After(pending.delay)
}

func (pending *isolation) separate(lane *historyLane, batch *liveBatch, err error) bool {
	var rejected *repository.RejectedSymbol
	if len(pending.items) != 0 || !errors.As(err, &rejected) {
		return false
	}
	kept := 0
	for pos, tick := range batch.ticks[:batch.size] {
		if tick.Symbol == rejected.Symbol {
			pending.items = append(pending.items, received{tick, batch.arrivals[pos]})
		} else {
			batch.ticks[kept], batch.arrivals[kept] = tick, batch.arrivals[pos]
			kept++
		}
	}
	if len(pending.items) == 0 {
		return false
	}
	batch.size = kept
	pending.symbol, pending.prefix = rejected.Symbol, len(pending.items)
	lane.runtime.oldest.Store(pending.items[0].at.UnixMilli())
	lane.runtime.isolated.Store(int64(pending.prefix))
	pending.schedule(lane)
	return true
}

func waitUntil(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return ctx.Err() == nil
	}
}

func (pending *isolation) retry(lane *historyLane, batch *liveBatch) {
	batch.size = 0
	for _, item := range pending.items[:pending.prefix] {
		batch.push(item)
	}
	if batch.deliver(lane) != nil {
		pending.schedule(lane)
		return
	}
	clear(pending.items[:pending.prefix])
	if suffix := pending.items[pending.prefix:]; len(suffix) != 0 {
		lane.replay = append(suffix, lane.replay...)
	}
	*pending = isolation{}
	lane.wake = nil
	lane.runtime.isolated.Store(0)
}

func (runtime *Runtime) consume(ctx context.Context) {
	lane := newHistoryLane(ctx, runtime)
	defer lane.close()
	defer func() {
		if unresolved := len(runtime.queue) + lane.unacked; unresolved > 0 {
			slog.Warn("live consumer stopped with unresolved admitted ticks", "unresolved_ticks", unresolved)
		}
	}()
	var pending isolation
	var batch liveBatch
	lane.blocked = pending.blocked
	idle := false
	for ctx.Err() == nil {
		if len(pending.items) > 0 && (idle || len(pending.items) >= maxIsolated || !time.Now().Before(pending.due)) {
			if !waitUntil(ctx, time.Until(pending.due)) {
				return
			}
			pending.retry(lane, &batch)
			idle = false
			continue
		}
		batch.size = 0
		for first := true; batch.size < liveBatchSize && len(pending.items) < maxIsolated; first = false {
			item, ok := lane.next(first)
			if !ok {
				if first && len(pending.items) == 0 {
					return
				}
				idle = first
				break
			}
			if pending.blocked(item.tick.Symbol) {
				pending.items = append(pending.items, item)
				runtime.isolated.Store(int64(len(pending.items)))
			} else {
				batch.push(item)
			}
		}
		delay := initialDelay
		for batch.size != 0 && ctx.Err() == nil {
			err := batch.deliver(lane)
			if err == nil {
				break
			}
			if pending.separate(lane, &batch, err) {
				continue
			}
			if !waitUntil(ctx, delay) {
				return
			}
			delay = min(2*delay, maxDelay)
		}
	}
}
