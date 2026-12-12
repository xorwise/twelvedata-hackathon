package worker

import (
	"context"
	"sync"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/market"
)

const (
	historyDeadline = 750 * time.Millisecond
	maxHolding      = 8192
	maxPriming      = 512
)

type historyWindow struct {
	specs []indicator.Spec
	bars  []engine.Bar
}

type historyFlight struct {
	symbol  string
	cancel  context.CancelFunc
	items   []received
	windows []historyWindow
}

type historyLane struct {
	ctx     context.Context
	cancel  context.CancelFunc
	runtime *Runtime
	history market.History
	queue   <-chan received
	unacked int
	held    map[string]*historyFlight
	active  int
	retry   map[string]time.Time
	staged  map[string]int64
	blocked func(string) bool
	wake    <-chan time.Time
	replay  []received
	ready   []received
	done    chan *historyFlight
	workers sync.WaitGroup
}

func newHistoryLane(ctx context.Context, runtime *Runtime) *historyLane {
	ctx, cancel := context.WithCancel(ctx)
	lane := &historyLane{ctx: ctx, cancel: cancel, runtime: runtime, queue: runtime.queue,
		held: make(map[string]*historyFlight), staged: make(map[string]int64),
		retry: make(map[string]time.Time), done: make(chan *historyFlight, maxPriming)}
	if runtime.REST != nil {
		lane.history.API = runtime.REST
	}
	return lane
}

func (lane *historyLane) close() {
	lane.cancel()
	lane.workers.Wait()
	lane.runtime.held.Store(0)
}

func (lane *historyLane) fallback(symbol string) {
	lane.runtime.degraded.Add(1)
	if len(lane.retry) >= maxHolding {
		for victim := range lane.retry {
			delete(lane.retry, victim)
			break
		}
	}
	lane.retry[symbol] = time.Now().Add(time.Minute)
}

func (lane *historyLane) release(flight *historyFlight, failed bool) {
	delete(lane.held, flight.symbol)
	flight.cancel()
	if failed {
		lane.fallback(flight.symbol)
	}
	lane.ready = flight.items
	flight.items = nil
}

func (lane *historyLane) complete(flight *historyFlight) map[string]bool {
	lane.active--
	if lane.held[flight.symbol] != flight {
		return nil
	}
	failed := false
	var verified map[string]bool
	if lane.blocked == nil || !lane.blocked(flight.symbol) {
		for _, window := range flight.windows {
			if len(window.bars) == 0 || lane.runtime.Core.Warm(flight.symbol, window.specs, window.bars) != nil {
				failed = true
			} else if len(flight.windows) > 1 {
				if verified == nil {
					verified = make(map[string]bool)
				}
				verified[window.specs[0].Interval] = true
			}
		}
	}
	lane.release(flight, failed)
	return verified
}

func popHistory(items *[]received) received {
	item := (*items)[0]
	(*items)[0] = received{}
	*items = (*items)[1:]
	if len(*items) == 0 {
		*items = nil
	}
	return item
}

func (lane *historyLane) stage(item received, verified map[string]bool) (received, bool) {
	if lane.history.API != nil {
		symbol := item.tick.Symbol
		if len(lane.retry) != 0 && item.at.Before(lane.retry[symbol]) {
			item.tick = lane.runtime.Core.HistoryFallback(item.tick, verified)
		}
		lane.staged[symbol] = max(lane.staged[symbol], item.tick.Time.Unix()/60)
	}
	return item, true
}

func (lane *historyLane) prepare(item received) (flight *historyFlight, flush bool) {
	symbol := item.tick.Symbol
	if lane.history.API == nil {
		return nil, false
	}
	if flight := lane.held[symbol]; flight != nil {
		return flight, false
	}
	if lane.blocked != nil && lane.blocked(symbol) || item.at.Before(lane.retry[symbol]) {
		return nil, false
	}
	previous, staged := lane.staged[symbol]
	if staged && item.tick.Time.Unix()/60 <= previous+1 {
		return nil, false
	}
	missing := lane.runtime.Core.MissingHistory(item.tick)
	if len(missing) == 0 {
		return nil, false
	}
	if staged {
		return nil, true
	}
	if lane.active >= maxPriming || lane.runtime.held.Load()+int64(max(1, len(lane.replay))) >= maxHolding {
		lane.fallback(symbol)
		return nil, false
	}
	return lane.start(item, missing), false
}

func (lane *historyLane) next(wait bool) (received, bool) {
	if wait {
		clear(lane.staged)
	}
	for lane.ctx.Err() == nil {
		var item received
		var source *[]received
		switch {
		case len(lane.replay) > 0:
			source = &lane.replay
		case len(lane.ready) > 0:
			source = &lane.ready
		default:
			if lane.queue == nil && len(lane.held) == 0 || !wait && len(lane.queue) == 0 && len(lane.done) == 0 {
				return received{}, false
			}
			var ok bool
			select {
			case <-lane.ctx.Done():
				return received{}, false
			case <-lane.wake:
				return received{}, false
			case flight := <-lane.done:
				verified := lane.complete(flight)
				if len(lane.ready) == 0 {
					continue
				}
				lane.runtime.held.Add(-1)
				return lane.stage(popHistory(&lane.ready), verified)
			case item, ok = <-lane.queue:
				if !ok {
					lane.queue = nil
					continue
				}
				lane.unacked++
			}
		}
		if source != nil {
			item = (*source)[0]
		}
		flight, flush := lane.prepare(item)
		if flush {
			if source == nil {
				lane.ready = []received{item}
				lane.runtime.held.Add(1)
			}
			return received{}, false
		}
		if source != nil {
			popHistory(source)
			if source == &lane.ready {
				lane.runtime.held.Add(-1)
			}
		}
		if flight == nil {
			return lane.stage(item, nil)
		}
		flight.items = append(flight.items, item)
		if lane.runtime.held.Add(1) >= maxHolding {
			lane.release(flight, true)
		}
	}
	return received{}, false
}

func (lane *historyLane) start(first received, missing map[string][]indicator.Spec) *historyFlight {
	ctx, cancel := context.WithDeadline(lane.ctx, first.at.Add(historyDeadline))
	flight := &historyFlight{symbol: first.tick.Symbol, cancel: cancel, windows: make([]historyWindow, len(missing))}
	lane.held[flight.symbol] = flight
	lane.active++
	lane.workers.Go(func() { lane.fetch(ctx, flight, missing) })
	return flight
}

func (lane *historyLane) fetch(ctx context.Context, flight *historyFlight, missing map[string][]indicator.Spec) {
	defer flight.cancel()
	var requests sync.WaitGroup
	position := 0
	for interval, specs := range missing {
		window := &flight.windows[position]
		position++
		requests.Go(func() {
			count := 0
			for _, spec := range specs {
				count = max(count, spec.Warmup)
			}
			bars, err := lane.history.Warmup(ctx, flight.symbol, interval, count)
			if err == nil {
				window.specs, window.bars = specs, bars
			}
		})
	}
	requests.Wait()
	lane.done <- flight
}
