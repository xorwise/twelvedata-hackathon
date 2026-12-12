package worker

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	scheduledPerSymbol = 2
	publicationRetries = 2
)

type jobKey struct {
	symbol, kind string
	inputs       [32]byte
}

type job struct {
	key                           jobKey
	specs                         []indicator.Spec
	subs                          []*engine.Subscription
	latest, since, due, scheduled time.Time
	provisional                   string
	err                           error
}

type progress struct {
	latest, next time.Time
	publication  string
	retries      int
}

func (state *progress) daily(now time.Time, provisional string) {
	previous := state.next
	state.next = now.Truncate(30 * time.Minute).Add(30 * time.Minute)
	if provisional == "" || provisional < state.publication {
		return
	}
	if provisional > state.publication {
		state.publication, state.retries = provisional, 0
	}
	if previous.After(now) && previous.Before(state.next) {
		state.next = previous
		return
	}
	if state.retries < publicationRetries {
		if retry := now.Add(time.Minute << state.retries); retry.Before(state.next) {
			state.next = retry
			state.retries++
		}
	}
}

type schedule struct {
	core       *engine.Engine
	history    market.History
	stats      *atomic.Uint64
	active     map[jobKey]bool
	progress   map[jobKey]progress
	pending    []*job
	waiting    map[string][]*job
	deferred   int
	work, done chan *job
}

func newSchedule(core *engine.Engine, history market.History, stats *atomic.Uint64) *schedule {
	return &schedule{core: core, history: history, stats: stats, active: make(map[jobKey]bool), progress: make(map[jobKey]progress), work: make(chan *job), done: make(chan *job)}
}

func (jobs *schedule) refresh(demand engine.Demand, now time.Time) {
	grouped := make(map[jobKey]*job)
	for symbol, specs := range demand.Cold {
		for _, spec := range specs {
			key := jobKey{symbol: symbol, kind: spec.Interval}
			if grouped[key] == nil {
				grouped[key] = &job{key: key}
			}
			grouped[key].specs = append(grouped[key].specs, spec)
		}
	}
	for _, sub := range demand.Scheduled {
		for _, symbol := range sub.Plan.Rule.Symbols {
			if rule.IsEval(symbol) {
				continue
			}
			key := jobKey{symbol: symbol, kind: sub.Plan.Rule.Mode, inputs: sub.Plan.DailyInputs}
			current := grouped[key]
			if current == nil {
				current = &job{key: key, since: sub.Created}
				grouped[key] = current
			}
			current.subs = append(current.subs, sub)
			if sub.Created.After(current.latest) {
				current.latest = sub.Created
			}
			if sub.Created.Before(current.since) {
				current.since = sub.Created
			}
		}
	}
	maps.DeleteFunc(jobs.progress, func(key jobKey, _ progress) bool { return grouped[key] == nil })
	var due []*job
	for key, entry := range grouped {
		prior := jobs.progress[key]
		if jobs.active[key] || (prior.next.After(now) && !entry.latest.After(prior.latest)) {
			continue
		}
		entry.due = prior.next
		entry.scheduled = now
		due = append(due, entry)
	}
	slices.SortFunc(due, func(left, right *job) int {
		if order := left.due.Compare(right.due); order != 0 {
			return order
		}
		return cmp.Compare(left.key.symbol, right.key.symbol)
	})
	jobs.interleave(due)
}

func (jobs *schedule) interleave(due []*job) {
	reserved := make(map[string]int)
	for key := range jobs.active {
		if key.kind == "daily" || key.kind == "news" {
			reserved[key.symbol]++
		}
	}
	jobs.pending = nil
	jobs.waiting = make(map[string][]*job)
	jobs.deferred = 0
	var rounds [scheduledPerSymbol][]*job
	for _, entry := range due {
		if len(entry.specs) > 0 {
			jobs.pending = append(jobs.pending, entry)
			continue
		}
		symbol := entry.key.symbol
		turn := reserved[symbol]
		if turn >= scheduledPerSymbol {
			jobs.waiting[symbol] = append(jobs.waiting[symbol], entry)
			jobs.deferred++
			continue
		}
		rounds[turn] = append(rounds[turn], entry)
		reserved[symbol]++
	}
	for _, round := range rounds {
		jobs.pending = append(jobs.pending, round...)
	}
}

func (jobs *schedule) complete(entry *job, now time.Time) {
	delete(jobs.active, entry.key)
	progress := jobs.progress[entry.key]
	progress.latest = entry.latest
	switch {
	case entry.err != nil:
		jobs.stats.Add(1)
		progress.next = now.Add(time.Minute)
		if !errors.Is(entry.err, gateway.ErrNotFound) {
			slog.Warn("market refresh deferred", "kind", entry.key.kind, "symbol", entry.key.symbol, "error", entry.err)
		}
	case entry.key.kind == "news":
		progress.next = now.Add(time.Minute)
	case entry.key.kind == "daily":
		progress.daily(now, entry.provisional)
	default:
		progress.next = now
	}
	jobs.progress[entry.key] = progress
	symbol := entry.key.symbol
	if queue := jobs.waiting[symbol]; len(entry.specs) == 0 && len(queue) > 0 {
		jobs.pending = append(jobs.pending, queue[0])
		jobs.deferred--
		queue[0] = nil
		if len(queue) == 1 {
			delete(jobs.waiting, symbol)
		} else {
			jobs.waiting[symbol] = queue[1:]
		}
	}
}

func (jobs *schedule) dispatched(head *job) {
	jobs.active[head.key] = true
	jobs.pending[0] = nil
	jobs.pending = jobs.pending[1:]
}

func (jobs *schedule) run(ctx context.Context, work <-chan *job) {
	for {
		select {
		case <-ctx.Done():
			return
		case entry := <-work:
			request, cancel := context.WithTimeout(ctx, 2*time.Minute)
			entry.err = jobs.process(request, entry)
			cancel()
			select {
			case jobs.done <- entry:
			case <-ctx.Done():
				return
			}
		}
	}
}

func provisionalDay(series []engine.Day, target string, studies []indicator.Spec) string {
	if target == "" || len(series) == 0 {
		return ""
	}
	last := len(series) - 1
	if series[last].Date < target {
		return target
	}
	if last > 0 {
		for _, study := range studies {
			_, previous := series[last-1].Frame.Values[study.Key]
			if _, current := series[last].Frame.Values[study.Key]; previous && !current {
				return target
			}
		}
	}
	return ""
}

func (jobs *schedule) process(ctx context.Context, entry *job) error {
	symbol := entry.key.symbol
	switch entry.key.kind {
	case "daily":
		plan := entry.subs[0].Plan
		series, target, err := jobs.history.ScheduledDaily(gateway.Background(ctx), plan, symbol, 60)
		if err != nil {
			return err
		}
		entry.provisional = provisionalDay(series, target, plan.Indicators)
		return jobs.core.ObserveDays(symbol, series, entry.subs...)
	case "news":
		cursor, err := jobs.core.NewsCursor(symbol, entry.since)
		if err != nil {
			return err
		}
		items, through, err := jobs.history.ReleaseWindow(gateway.Background(ctx), symbol, cursor, entry.scheduled)
		if err != nil {
			return err
		}
		return jobs.core.ObserveNewsContext(ctx, symbol, through, items, entry.subs...)
	default:
		count := 0
		for _, spec := range entry.specs {
			count = max(count, spec.Warmup)
		}
		bars, err := jobs.history.Warmup(ctx, symbol, entry.key.kind, count)
		if err != nil {
			return err
		}
		return jobs.core.Warm(symbol, entry.specs, bars)
	}
}
