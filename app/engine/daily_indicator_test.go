package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const dailySMA = `{"indicator":{"name":"sma","interval":"1day","time_period":2}}`
const dailyCross = `{"left":` + dailySMA + `,"op":"crosses_above","right":{"value":10}}`
const dailyLevel = `{"left":` + dailySMA + `,"op":"gt","right":{"value":5}}`

func TestDailyIndicatorCorrectionAfterRestart(test *testing.T) {
	for _, timing := range []string{"same date", "catch up"} {
		test.Run(timing, func(test *testing.T) {
			fixture := newEngineFixture(test)
			cross := fixture.subscribe("cross", dailyCross, "BTC/USD")
			level := fixture.subscribe("level", dailyLevel, "BTC/USD")
			key := cross.Plan.Indicators[0].Key
			first := Day{"2026-01-05", rule.Frame{Valid: true, Price: 9, Values: map[string]float64{key: 9}}}
			missing := Day{"2026-01-06", rule.Frame{Valid: true, Price: 9}}
			corrected := Day{missing.Date, rule.Frame{Valid: true, Price: 9, Values: map[string]float64{key: 11}}}
			next := Day{"2026-01-07", rule.Frame{Valid: true, Price: 9, Values: map[string]float64{key: 13}}}
			poll := func(days ...Day) {
				test.Helper()
				fixture.open()
				cross = fixture.lookup(cross.User, cross.Plan.Rule.ID)
				level = fixture.lookup(level.User, level.Plan.Rule.ID)
				fixture.must(fixture.ObserveDays("BTC/USD", days, cross, level))
			}
			poll(first)
			poll(first, missing)
			poll(missing)
			if len(fixture.alerts(cross.User)) != 0 || len(fixture.alerts(level.User)) != 1 {
				test.Fatal("incomplete candle changed the inbox")
			}
			if timing == "same date" {
				poll(corrected)
				if len(fixture.alerts(cross.User)) != 1 || len(fixture.alerts(level.User)) != 1 {
					test.Fatal("correction was not applied on its own date")
				}
			}
			poll(first, corrected, next)
			poll(corrected, next)
			crosses, levels := fixture.alerts(cross.User), fixture.alerts(level.User)
			if len(crosses) != 1 || crosses[0].Triggered.Format(time.DateOnly) != corrected.Date || len(levels) != 1 || levels[0].Triggered.Format(time.DateOnly) != first.Date {
				test.Fatalf("expected one Jan 6 cross and one Jan 5 level, got %d crosses and %d levels", len(crosses), len(levels))
			}
			var values rule.Values
			fixture.must(json.Unmarshal(crosses[0].Values, &values))
			if values.Previous[key] != float64(9) || values.Current[key] != float64(11) {
				test.Fatalf("expected corrected 9 to 11 crossing: %+v", values)
			}
		})
	}
}

func TestDailyIndicatorInitialGapAndFieldRefresh(test *testing.T) {
	fixture := newEngineFixture(test)
	const field = `{"left":{"field":"` + surprisePath + `"},"op":"gt","right":{"value":0}}`
	all := fixture.subscribe("all", `{"all":[`+dailyCross+`,`+field+`]}`, "ABC")
	anyMatch := fixture.subscribe("any", `{"any":[`+dailyCross+`,`+field+`]}`, "ABC")
	key := all.Plan.Indicators[0].Key
	first := Day{"2026-01-05", rule.Frame{Valid: true, Price: 9, Values: map[string]float64{key: 9}}}
	partial := Day{"2026-01-06", rule.Frame{Valid: true, Price: 10, Values: map[string]float64{surprisePath: 2}}}
	complete := Day{partial.Date, rule.Frame{Valid: true, Price: 10, Values: map[string]float64{key: 11, surprisePath: 2}}}
	observe := func(days ...Day) error { return fixture.ObserveDays("ABC", days, all, anyMatch) }
	fixture.must(observe(first, partial))
	if len(fixture.alerts(anyMatch.User)) != 1 || len(fixture.alerts(all.User)) != 0 {
		test.Fatal("the available branch should match independently of the indicator")
	}
	fixture.must(observe(Day{partial.Date, rule.Frame{Valid: true, Price: 10}}))
	fixture.must(observe(partial))
	if len(fixture.alerts(anyMatch.User)) != 2 {
		test.Fatal("a pending indicator blocked the independent field's reactivation")
	}
	fixture.open()
	all = fixture.lookup(all.User, all.Plan.Rule.ID)
	anyMatch = fixture.lookup(anyMatch.User, anyMatch.Plan.Rule.ID)
	fixture.reject("UPDATE ON daily", func() error { return observe(complete) })
	if len(fixture.alerts(all.User)) != 0 {
		test.Fatal("correction escaped a rolled-back checkpoint")
	}
	fixture.must(observe(complete))
	fixture.must(observe(partial))
	fixture.must(observe(Day{partial.Date, rule.Frame{Valid: true, Price: 10, Values: map[string]float64{key: 11}}}))
	fixture.must(observe(complete))
	if len(fixture.alerts(all.User)) != 2 || len(fixture.alerts(anyMatch.User)) != 2 {
		test.Fatal("only a missing fundamental should rearm the gated crossing")
	}
}

func TestDailyIndicatorPartialUpdatesAccumulate(test *testing.T) {
	fixture := newEngineFixture(test)
	const rsi = `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":50}}`
	sub := fixture.subscribe("owner", `{"all":[`+dailyCross+`,`+rsi+`]}`, "ABC")
	smaKey, rsiKey := sub.Plan.Indicators[0].Key, sub.Plan.Indicators[1].Key
	first := Day{"2026-01-05", rule.Frame{Valid: true, Values: map[string]float64{smaKey: 10, rsiKey: 60}}}
	partial := Day{"2026-01-06", rule.Frame{Valid: true, Values: map[string]float64{smaKey: 11}}}
	other := Day{partial.Date, rule.Frame{Valid: true, Values: map[string]float64{rsiKey: 0}}}
	fixture.must(fixture.ObserveDays("ABC", []Day{first, partial}, sub))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(fixture.ObserveDays("ABC", []Day{other}, sub))
	fixture.must(fixture.ObserveDays("ABC", []Day{partial}, sub))
	if len(fixture.alerts(sub.User)) != 1 || len(other.Frame.Values) != 1 || len(partial.Frame.Values) != 1 {
		test.Fatal("expected one activation without modifying either partial input")
	}
}

func TestDailyIndicatorSparseCloseDoesNotBridgeOrStall(test *testing.T) {
	fixture := newEngineFixture(test)
	cross := fixture.subscribe("cross", dailyCross, "ABC")
	level := fixture.subscribe("level", dailyLevel, "ABC")
	key := cross.Plan.Indicators[0].Key
	days := []Day{
		{"2026-01-05", rule.Frame{Valid: true, Values: map[string]float64{key: 9}}},
		{"2026-01-06", rule.Frame{Valid: true}},
		{"2026-01-07", rule.Frame{Valid: true, Values: map[string]float64{key: 11}}},
		{"2026-01-08", rule.Frame{Valid: true, Values: map[string]float64{key: 10}}},
		{"2026-01-09", rule.Frame{Valid: true, Values: map[string]float64{key: 12}}},
	}
	for index := range days {
		fixture.must(fixture.ObserveDays("ABC", days[:index+1], cross, level))
	}
	for _, sub := range []*Subscription{cross, level} {
		hits := Backtest(sub.Plan, "ABC", days, len(days))
		alerts := fixture.alerts(sub.User)
		if len(alerts) != len(hits) {
			test.Fatalf("%s: expected %d sparse matches, got %d", sub.User, len(hits), len(alerts))
		}
		for index, hit := range hits {
			if alerts[index].Triggered.Format(time.DateOnly) != hit.Date {
				test.Fatalf("%s: expected %s, got %v", sub.User, hit.Date, alerts[index].Triggered)
			}
		}
	}
}
