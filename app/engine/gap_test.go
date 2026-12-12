package engine

import (
	"testing"
	"time"
)

func TestGapSeedSurvivesRestartWithoutRewritingOpenOrFuture(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	sub := fixture.subscribe("user", smaAtLeast("1min", 3, 15), symbol, "EVAL:NEVER")
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	if len(fixture.MissingHistory(first)["1min"]) != 1 || len(fixture.MissingHistory(tickAt("EVAL:NEVER", 0, 10))) != 0 {
		test.Fatal("incorrect cold dependencies")
	}
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, []Bar{{start - 180, 10}, {start - 120, 10}, {start - 60, 10}}))
	fixture.must(fixture.Apply(WebSocket, []Tick{first}))
	fixture.open()
	resumed := tickAt(symbol, 3*time.Minute, 99)
	if len(fixture.MissingHistory(tickAt(symbol, time.Minute, 10))) != 0 || len(fixture.MissingHistory(resumed)["1min"]) != 1 {
		test.Fatal("a normal rollover is not a gap")
	}
	seed := []Bar{{start, 999}, {start + 60, 20}, {start + 120, 21}, {start + 180, 1000}}
	warm := func() error { return fixture.Warm(symbol, sub.Plan.Indicators, seed) }
	fixture.reject("UPDATE ON snapshots", warm)
	if len(fixture.MissingHistory(resumed)) == 0 {
		test.Fatal("failed gap repair escaped transaction")
	}
	fixture.must(warm())
	fixture.open()
	if len(fixture.MissingHistory(resumed)) != 0 {
		test.Fatal("persisted repair requested twice")
	}
	fixture.must(fixture.Apply(WebSocket, []Tick{resumed, resumed}))
	fixture.checkSMA(sub, 17, resumed)
	trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 8)
	fixture.must(err)
	if trace.Observed != 3 || len(trace.Frames) != 2 || !trace.Frames[0].Fired || trace.Frames[1].Fired {
		test.Fatalf("unexpected synthetic ticks or duplicate gap alert: %+v", trace)
	}
}
