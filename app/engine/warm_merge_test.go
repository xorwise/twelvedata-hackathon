package engine

import (
	"slices"
	"testing"
	"time"
)

func TestWarmRefreshPreservesUnconsumedSeed(test *testing.T) {
	for _, order := range []string{"earlier-first", "later-first"} {
		test.Run(order, func(test *testing.T) {
			fixture := newEngineFixture(test)
			const symbol = "AAA"
			sub := fixture.subscribe("user", smaAtLeast("1min", 2, 20), symbol)
			first := tickAt(symbol, 0, 1)
			start := first.Time.Unix()
			bars := []Bar{{start - 120, 30}, {start - 60, 30}, {start + 60, 10}, {start + 120, 10}}
			initial, refresh := bars[:2], bars[2:]
			if order == "later-first" {
				initial, refresh = refresh, initial
			}
			warm := func(window []Bar) error { return fixture.Warm(symbol, sub.Plan.Indicators, window) }
			seed := func() []Bar { return fixture.states[symbol].Tracks[sub.Plan.Indicators[0].Key].Seed }
			fixture.must(warm(initial))
			fixture.reject("UPDATE ON snapshots", func() error { return warm(refresh) })
			if !slices.Equal(seed(), initial) {
				test.Fatalf("rollback changed the published seed: %+v", seed())
			}
			fixture.must(warm(refresh))
			fixture.must(warm([]Bar{{start - 60, 999}, {start + 60, 999}}))
			fixture.open()
			if !slices.Equal(seed(), bars) {
				test.Fatalf("stored seed lost or rewrote a candle: %+v", seed())
			}
			fixture.must(fixture.Apply(WebSocket, []Tick{first, tickAt(symbol, 3*time.Minute, 1)}))
			fixture.checkSMA(sub, 30, first)
			if fixture.states[symbol].Last.Values[sub.Plan.Indicators[0].Key] != 10 {
				test.Fatal("the later window did not survive the first tick")
			}
		})
	}
}
