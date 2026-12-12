package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func smaAtLeast(interval string, period, level int) string {
	return fmt.Sprintf(`{"left":{"indicator":{"name":"sma","interval":%q,"time_period":%d}},"op":"gte","right":{"value":%d}}`, interval, period, level)
}

func (fixture *engineFixture) checkSMA(sub *Subscription, value float64, ticks ...Tick) {
	fixture.test.Helper()
	alerts := fixture.alerts(sub.User)
	if len(alerts) != len(ticks) {
		fixture.test.Fatalf("%s: expected %d alerts, got %+v", sub.User, len(ticks), alerts)
	}
	key := sub.Plan.Indicators[0].Key
	for index, alert := range alerts {
		var values rule.Values
		fixture.must(json.Unmarshal(alert.Values, &values))
		tick := ticks[index]
		if alert.RuleID != sub.Plan.Rule.ID || alert.Symbol != tick.Symbol || alert.Triggered != tick.Time || values.Price != tick.Price || values.Current[key] != value {
			fixture.test.Fatalf("%s: expected %s=%v at %+v, got %s at %s", sub.User, key, value, tick, alert.Values, alert.Triggered)
		}
	}
}

func TestClosedCandlesSharedAcrossSubscriptions(test *testing.T) {
	for interval, width := range map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour} {
		test.Run(interval, func(test *testing.T) {
			fixture := newEngineFixture(test)
			const symbol = "EVAL:A"
			condition := smaAtLeast(interval, 2, 12)
			first := fixture.subscribe("first", condition, symbol)
			fixture.must(fixture.Apply(Eval, []Tick{
				tickAt(symbol, 0, 100), tickAt(symbol, width-1, 8),
				tickAt(symbol, width, 100), tickAt(symbol, 2*width-1, 16),
			}))
			fixture.checkSMA(first, 12)
			fixture.open()
			boundary := tickAt(symbol, 4*width+1, 50)
			fixture.must(fixture.Apply(Eval, []Tick{boundary, tickAt(symbol, 4*width+2, 2)}))
			fixture.checkSMA(first, 12, boundary)
			second := fixture.subscribe("second", condition, symbol)
			fixture.open()
			if stats := fixture.Stats(); stats.Groups != 1 || stats.Indicators != 1 || stats.Rules != 2 || len(fixture.Demand().Symbols) != 0 {
				test.Fatalf("expected one shared, synthetic-only dependency: %+v", stats)
			}
			joined := tickAt(symbol, 4*width+3, 2)
			fixture.must(fixture.Apply(Eval, []Tick{joined}))
			fixture.checkSMA(first, 12, boundary)
			fixture.checkSMA(second, 12, joined)
			fixture.must(fixture.Delete(first.User, first.Plan.Rule.ID))
			rearmed := tickAt(symbol, 6*width, 12)
			fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 5*width, 22), rearmed}))
			fixture.checkSMA(first, 12, boundary)
			fixture.checkSMA(second, 12, joined, rearmed)
			fixture.must(fixture.Delete(second.User, second.Plan.Rule.ID))
			if stats := fixture.Stats(); stats.Symbols != 0 || stats.Indicators != 0 || stats.Groups != 0 {
				test.Fatalf("last deletion leaked dependencies: %+v", stats)
			}
			fixture.open()
			fresh := fixture.subscribe("fresh", condition, symbol)
			ready := tickAt(symbol, 9*width, 1)
			fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 7*width, 12), tickAt(symbol, 8*width, 12), ready}))
			fixture.checkSMA(fresh, 12, ready)
		})
	}
}

func TestCrossingUsesPreviousClosedIndicatorEvenAtUnchangedPrice(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:A"
	const condition = `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":2}}}`
	sub := fixture.subscribe("owner", condition, symbol)
	ticks := []Tick{
		tickAt(symbol, 0, 8), tickAt(symbol, time.Minute, 12),
		tickAt(symbol, 2*time.Minute, 11), tickAt(symbol, 2*time.Minute+1, 10),
		tickAt(symbol, 2*time.Minute+2, 11), tickAt(symbol, 2*time.Minute+3, 12),
		tickAt(symbol, 3*time.Minute, 12), tickAt(symbol, 3*time.Minute+1, 10),
		tickAt(symbol, 4*time.Minute, 10), tickAt(symbol, 4*time.Minute+1, 11),
		tickAt(symbol, 5*time.Minute, 11), tickAt(symbol, 5*time.Minute+1, 11),
	}
	fixture.must(fixture.Apply(Eval, ticks[:10]))
	fixture.open()
	fixture.must(fixture.Apply(Eval, ticks[10:]))
	alerts := fixture.alerts(sub.User)
	if len(alerts) != 2 || alerts[0].Triggered != ticks[4].Time || alerts[1].Triggered != ticks[10].Time {
		test.Fatalf("expected one intrabar crossing and one moving threshold crossing: %+v", alerts)
	}
	var details rule.Values
	fixture.must(json.Unmarshal(alerts[1].Values, &details))
	key := sub.Plan.Indicators[0].Key
	if details.Previous[key] != 11.0 || details.Current[key] != 10.5 {
		test.Fatalf("wrong indicator snapshots: %s", alerts[1].Values)
	}
	decisions, err := Replay(sub.Plan, ticks)
	fixture.must(err)
	for index, decision := range decisions {
		if decision.Fired != (index == 4 || index == 10) {
			test.Fatalf("replay diverged at tick %d: %+v", index, decision)
		}
	}
}

func TestLiveWarmupMergesOnlyNonoverlappingBars(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	fixture.must(fixture.LimitStream(1))
	sub := fixture.subscribe("owner", smaAtLeast("1min", 3, 5), "btc/usd", symbol)
	if _, err := fixture.Create("other", rule.Rule{Name: "extra", Symbols: []string{"ETH/USD"}, Condition: json.RawMessage(aboveTen)}); !errors.Is(err, ErrInvalid) {
		test.Fatalf("stream limit: %v", err)
	}
	first := tickAt(symbol, 0, 10)
	fixture.must(fixture.Apply(WebSocket, []Tick{
		first, tickAt(symbol, time.Minute, 20), tickAt(symbol, time.Second, 1000), tickAt("ETH/USD", 0, 1000),
	}))
	if stats := fixture.Stats(); stats.Ticks != 2 || stats.Late != 1 || stats.StreamDemand != 1 {
		test.Fatalf("stale or unsubscribed tick affected live state: %+v", stats)
	}
	fixture.open()
	work := fixture.Demand()
	if len(work.Symbols) != 1 || work.Symbols[0] != symbol || len(work.Cold[symbol]) != 1 {
		test.Fatalf("pending bar did not survive reopen: %+v", work)
	}
	start := first.Time.Unix()
	bars := []Bar{{start - 120, 1}, {start - 60, 4}, {start, 999}, {start + 60, 999}}
	warm := func() error { return fixture.Warm(symbol, work.Cold[symbol], bars) }
	fixture.reject("UPDATE ON snapshots", warm)
	if len(fixture.Demand().Cold[symbol]) != 1 {
		test.Fatal("failed warmup published state")
	}
	fixture.must(warm())
	fixture.open()
	if len(fixture.Demand().Cold) != 0 {
		test.Fatal("warmup was not durable")
	}
	next := tickAt(symbol, time.Minute+1, 30)
	fixture.must(fixture.Apply(WebSocket, []Tick{next}))
	fixture.checkSMA(sub, 5, next)
}

func TestRuleMutationRollbackPreservesSharedState(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:A"
	condition := smaAtLeast("1min", 2, 12)
	fixture.reject("INSERT ON rules", func() error {
		_, err := fixture.Create("failed", rule.Rule{Name: "failed", Symbols: []string{symbol}, Condition: json.RawMessage(condition)})
		return err
	})
	if fixture.Stats() != (Stats{}) || len(fixture.states) != 0 || len(fixture.List("failed")) != 0 {
		test.Fatal("rejected rule was bound")
	}
	fixture.subscribe("price", aboveTen, symbol)
	sub := fixture.subscribe("indicator", condition, symbol)
	trigger := tickAt(symbol, 2*time.Minute, 12)
	fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 0, 12), tickAt(symbol, time.Minute, 12), trigger, tickAt(symbol, 2*time.Minute+1, 12)}))
	remove := func() error { return fixture.Delete(sub.User, sub.Plan.Rule.ID) }
	fixture.reject("UPDATE ON snapshots", remove)
	fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 2*time.Minute+2, 12)}))
	fixture.checkSMA(sub, 12, trigger)
	fixture.open()
	fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(remove())
	fixture.open()
	snapshot := fixture.states[symbol]
	if snapshot == nil || snapshot.Last.Price != 12 || len(snapshot.Tracks)+len(snapshot.Last.Values)+len(snapshot.Before.Values) != 0 || fixture.Stats().Indicators != 0 {
		test.Fatalf("expected only shared price state after pruning: %+v", snapshot)
	}
}

func TestLateWarmupRefinesCrossingWithoutRewritingHistory(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	const condition = `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":2}}}`
	cross := fixture.subscribe("cross", condition, symbol)
	level := fixture.subscribe("level", smaAtLeast("1min", 2, 10), symbol)
	held := fixture.subscribe("held", `{"any":[`+condition+`,{"left":{"price":{}},"op":"gt","right":{"value":5}}]}`, symbol)
	first := tickAt(symbol, 0, 9)
	fixture.must(fixture.Apply(WebSocket, []Tick{first}))
	start := first.Time.Unix()
	bars := []Bar{{start - 120, 10}, {start - 60, 10}, {start, 1000}}
	fixture.must(fixture.Warm(symbol, cross.Plan.Indicators, bars))
	fixture.open()
	late := fixture.subscribe("late", condition, symbol)
	second := tickAt(symbol, time.Second, 11)
	fixture.must(fixture.Apply(WebSocket, []Tick{second, tickAt(symbol, 2*time.Second, 11)}))
	fixture.checkSMA(cross, 10, second)
	fixture.checkSMA(level, 10, second)
	fixture.checkSMA(late, 10)
	if hits := fixture.alerts(held.User); len(hits) != 1 || hits[0].Triggered != first.Time {
		test.Fatal("warm-up changed a previously committed truth value")
	}
	for _, sub := range []*Subscription{cross, level, late, held} {
		trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 8)
		fixture.must(err)
		if len(trace.Frames) != 2 || trace.Frames[0].Fired != (sub == cross || sub == level) || trace.Frames[1].Fired {
			test.Fatalf("trace %s diverged from committed decisions: %+v", sub.User, trace)
		}
		previous := trace.Frames[0].Values.Previous[cross.Plan.Indicators[0].Key]
		if sub == late && previous != nil || sub != late && previous != 10.0 {
			test.Fatalf("wrong previous SMA for %s: %v", sub.User, previous)
		}
	}
}
