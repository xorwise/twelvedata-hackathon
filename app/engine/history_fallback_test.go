package engine

import (
	"testing"
	"time"
)

func TestGapFallbackSurvivesRestartAndKeepsLiveCloses(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "AAA"
	sub := fixture.subscribe("user", smaAtLeast("1min", 5, 100), symbol)
	spec := sub.Plan.Indicators[0]
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, []Bar{{start - 60, 5}}))
	fixture.must(fixture.Apply(WebSocket, []Tick{first}))
	gap := fixture.HistoryFallback(tickAt(symbol, 3*time.Minute, 15), nil)
	apply := func() error { return fixture.Apply(WebSocket, []Tick{gap}) }
	fixture.reject("UPDATE ON snapshots", apply)
	if len(fixture.Demand().Cold[symbol]) != 0 {
		test.Fatal("rolled back gap changed the published track")
	}
	fixture.must(apply())
	fixture.must(fixture.Apply(WebSocket, []Tick{tickAt(symbol, 3*time.Minute+1, 16), tickAt(symbol, 4*time.Minute, 30)}))
	fixture.open()
	if len(fixture.Demand().Cold[symbol]) != 1 {
		test.Fatal("restart lost the gap")
	}
	warm := func() error {
		return fixture.Warm(symbol, sub.Plan.Indicators, []Bar{
			{start - 60, 900}, {start, 900}, {start + 60, 20}, {start + 120, 21}, {start + 180, 900}, {start + 240, 900},
		})
	}
	fixture.reject("UPDATE ON snapshots", warm)
	fixture.must(warm())
	fixture.open()
	fixture.must(fixture.Apply(WebSocket, []Tick{tickAt(symbol, 4*time.Minute+1, 31)}))
	if got := fixture.states[symbol].Last.Values[spec.Key]; got != (5+10+20+21+16)/5.0 {
		test.Fatalf("repair overwrote a live close or duplicated history: %v", got)
	}
}

func TestGapFallbackNeedsContiguousLiveWarmup(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "AAA"
	sub := fixture.subscribe("user", smaAtLeast("1min", 2, 20), symbol)
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, []Bar{{start - 120, 10}, {start - 60, 10}}))
	fixture.must(fixture.Apply(WebSocket, []Tick{first}))
	for _, minute := range []int{3, 4, 7, 8} {
		tick := fixture.HistoryFallback(tickAt(symbol, time.Duration(minute)*time.Minute, 20), nil)
		fixture.must(fixture.Apply(WebSocket, []Tick{tick}))
		if len(fixture.states[symbol].Last.Values) != 0 || len(fixture.MissingHistory(tick)) != 1 {
			test.Fatalf("premature warmup at minute %d", minute)
		}
	}
	ready := tickAt(symbol, 9*time.Minute, 10)
	fixture.must(fixture.Apply(WebSocket, []Tick{ready}))
	fixture.checkSMA(sub, 20, ready)
	if len(fixture.MissingHistory(ready)) != 0 {
		test.Fatal("live warmup still requests history")
	}
}
