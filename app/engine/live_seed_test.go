package engine

import (
	"testing"
	"time"
)

func TestLiveSeedRollsForwardOnlyAfterCommit(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	sub := fixture.subscribe("user", smaAtLeast("1min", 2, 20), symbol, "EVAL:ONLY")
	spec := sub.Plan.Indicators[0]
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	bars := []Bar{
		{start - 120, 6}, {start - 60, 10}, {start - 30, 900}, {start, 900}, {start + 30, 900},
		{start + 60, 900}, {start + 120, 30}, {start + 180, 900}, {start + 240, 100},
	}
	fixture.must(fixture.Warm("EVAL:ONLY", sub.Plan.Indicators, bars))
	if len(fixture.states["EVAL:ONLY"].Tracks) != 0 || len(fixture.MissingHistory(tickAt("EVAL:ONLY", 0, 1))) != 0 {
		test.Fatal("REST history leaked into an evaluation symbol")
	}
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, bars))
	check := func(want float64, remaining int) {
		test.Helper()
		snapshot := fixture.states[symbol]
		seed := snapshot.Tracks[spec.Key].Seed
		if snapshot.Last.Values[spec.Key] != want || len(seed) != remaining || (remaining == 0 && seed != nil) {
			test.Fatalf("expected SMA %v and %d remaining bars, got %v and %+v", want, remaining, snapshot.Last.Values, seed)
		}
	}
	fixture.must(fixture.Apply(WebSocket, []Tick{first, tickAt(symbol, 30*time.Second, 14)}))
	check(8, 4)
	fixture.open()
	fixture.must(fixture.Apply(WebSocket, []Tick{tickAt(symbol, time.Minute, 20)}))
	check(12, 3)
	resumed := tickAt(symbol, 3*time.Minute, 40)
	if len(fixture.MissingHistory(resumed)) != 0 {
		test.Fatal("requested a gap already covered by the seed")
	}
	counts := []int{0}
	apply := func() error { return fixture.ApplyLive([]Tick{resumed}, counts) }
	fixture.reject("UPDATE ON snapshots", apply)
	check(12, 3)
	fixture.checkSMA(sub, 25)
	if counts[0] != 0 {
		test.Fatal("rolled-back alert was visible")
	}
	fixture.open()
	fixture.must(apply())
	check(25, 1)
	fixture.checkSMA(sub, 25, resumed)
	fixture.open()
	fixture.must(fixture.Apply(WebSocket, []Tick{tickAt(symbol, 5*time.Minute, 3)}))
	check(70, 0)
	fixture.checkSMA(sub, 25, resumed)
}

func TestLateWarmupFillsGapsBetweenPendingLiveBars(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	sub := fixture.subscribe("user", smaAtLeast("1min", 3, 30), symbol)
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	fixture.must(fixture.Apply(WebSocket, []Tick{first, tickAt(symbol, 2*time.Minute, 40), tickAt(symbol, 4*time.Minute, 50)}))
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, []Bar{
		{start - 60, 2}, {start, 900}, {start + 60, 20}, {start + 120, 900}, {start + 180, 30}, {start + 240, 900}, {start + 300, 61},
	}))
	fixture.open()
	next := tickAt(symbol, 4*time.Minute+time.Second, 50)
	fixture.must(fixture.Apply(WebSocket, []Tick{next, tickAt(symbol, 6*time.Minute, 1)}))
	fixture.checkSMA(sub, 30, next)
	if got := fixture.states[symbol].Last.Values[sub.Plan.Indicators[0].Key]; got != 47 {
		test.Fatalf("expected the last live close between two REST closes, got %v", got)
	}
}

func TestLiveSeedStaysWithinStudyBudget(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	sub := fixture.subscribe("user", smaAtLeast("1min", 2, 1), symbol)
	spec := sub.Plan.Indicators[0]
	limit := studySlots(spec)
	first := tickAt(symbol, 0, 1)
	bars := make([]Bar, 3*limit)
	for index := range bars {
		bars[index] = Bar{first.Time.Unix() + int64(index)*60, 2}
	}
	for _, end := range []int{2 * limit, 3 * limit} {
		fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, bars[:end]))
		seed := fixture.states[symbol].Tracks[spec.Key].Seed
		if len(seed) != limit || seed[0] != bars[end-limit] || seed[limit-1] != bars[end-1] {
			test.Fatal("a refresh retained more than the latest study window")
		}
	}
	fixture.must(fixture.Apply(WebSocket, []Tick{first}))
	fixture.checkSMA(sub, 2)
}
