package engine

import (
	"errors"
	"slices"
	"testing"
	"time"
)

const liveLevel = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`

func TestReceivedFencesSharedPlansByArrivalNotMarketTime(test *testing.T) {
	for _, wrapper := range []string{"", "all", "any"} {
		test.Run("group-"+wrapper, func(test *testing.T) {
			fixture := newEngineFixture(test)
			level, cross := liveLevel, aboveTen
			if wrapper != "" {
				level = `{"` + wrapper + `":[` + level + `]}`
				cross = `{"` + wrapper + `":[` + cross + `]}`
			}
			old := fixture.subscribe("old", cross, "AAA", "BBB")
			queued := time.Now()
			middle := fixture.subscribe("middle", level, "AAA", "BBB")
			fresh := fixture.subscribe("fresh", cross, "AAA", "BBB")
			accepted := time.Now()
			last := fixture.subscribe("last", level, "AAA", "BBB")
			now := time.Now()
			ticks := []Tick{
				tickAt("AAA", 0, 9), tickAt("BBB", 1, 11), tickAt("BBB", 0, 5),
				tickAt("AAA", 0, 11), tickAt("BBB", 1, 11),
				tickAt("AAA", 0, 11), tickAt("BBB", 1, 11),
				tickAt("AAA", 0, 9), tickAt("AAA", 0, 11),
			}
			arrivals := []time.Time{queued, queued, queued, accepted, accepted, now, now, now, now}
			counts := make([]int, len(ticks))
			fixture.must(fixture.ApplyReceived(ticks, arrivals, counts))
			if !slices.Equal(counts, []int{0, 0, 0, 2, 1, 1, 1, 0, 4}) || fixture.Stats().Late != 1 {
				test.Fatalf("wrong membership or timestamp filtering: %v, %+v", counts, fixture.Stats())
			}
			for _, check := range []struct {
				sub    *Subscription
				symbol string
				fired  []bool
			}{
				{old, "AAA", []bool{false, true, false, false, true}},
				{middle, "AAA", []bool{true, false, false, true}},
				{middle, "BBB", []bool{true, false}},
				{fresh, "AAA", []bool{false, false, false, true}},
				{last, "AAA", []bool{true, false, true}},
				{last, "BBB", []bool{true}},
			} {
				trace, err := fixture.Trace(check.sub.User, check.sub.Plan.Rule.ID, check.symbol, 32)
				fixture.must(err)
				if trace.Observed != uint64(len(check.fired)) || len(trace.Frames) != len(check.fired) {
					test.Fatalf("%s: wrong trace window: %+v", check.sub.User, trace)
				}
				for pos, want := range check.fired {
					if trace.Frames[pos].Fired != want {
						test.Fatalf("%s: frame %d: %+v", check.sub.User, pos, trace.Frames[pos])
					}
				}
			}
			fixture.open()
			for name, want := range map[string]int{"old": 2, "middle": 3, "fresh": 1, "last": 3} {
				if got := len(fixture.alerts(name)); got != want {
					test.Fatalf("%s: got %d durable alerts, want %d", name, got, want)
				}
			}
		})
	}
}

func TestReceivedRollbackAndReopenBeforeFirstEligibleTick(test *testing.T) {
	fixture := newEngineFixture(test)
	old := fixture.subscribe("owner", liveLevel, "AAA")
	queued := time.Now()
	fixture.must(fixture.Delete(old.User, old.Plan.Rule.ID))
	level := fixture.subscribe("owner", liveLevel, "AAA", "BBB")
	cross := fixture.subscribe("other", `{"all":[`+aboveTen+`]}`, "AAA", "BBB")
	ticks := []Tick{tickAt("AAA", 0, 9), tickAt("BBB", 0, 11)}
	counts := []int{2, 3}
	if err := fixture.ApplyReceived(ticks, []time.Time{queued}, counts); !errors.Is(err, ErrInvalid) || !slices.Equal(counts, []int{0, 0}) {
		test.Fatalf("wrong arrival count: %v %v", err, counts)
	}
	apply := func() error { return fixture.ApplyReceived(ticks, []time.Time{queued, queued}, counts) }
	before := fixture.Stats()
	fixture.reject("UPDATE ON rules", apply)
	if before != fixture.Stats() || len(level.starts) != 0 || len(cross.starts) != 0 || !slices.Equal(counts, []int{0, 0}) {
		test.Fatal("rolled back fence escaped into live state")
	}
	fixture.must(apply())
	for _, sub := range []*Subscription{level, cross} {
		for _, symbol := range sub.Plan.Rule.Symbols {
			trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 32)
			fixture.must(err)
			if trace.Observed != 0 || len(trace.Frames) != 0 || sub.starts[symbol] != 1 {
				test.Fatalf("exposed pre-creation history: %+v %+v", trace, sub.starts)
			}
		}
	}
	fixture.open()
	fixture.must(fixture.ApplyLive([]Tick{tickAt("AAA", 0, 11), tickAt("BBB", 0, 11)}, counts))
	if !slices.Equal(counts, []int{1, 1}) || len(fixture.alerts("owner")) != 2 || len(fixture.alerts("other")) != 0 {
		test.Fatalf("first eligible price inherited an old edge: %v", counts)
	}
	fixture.must(fixture.ApplyLive([]Tick{tickAt("AAA", 0, 9), tickAt("AAA", 0, 11)}, counts))
	if !slices.Equal(counts, []int{0, 2}) || len(fixture.alerts("other")) != 1 {
		test.Fatal("eligible crossing lost after restart")
	}
}
