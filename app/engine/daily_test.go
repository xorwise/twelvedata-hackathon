package engine

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestDailyGroupIndependentCursorsAndDeletion(test *testing.T) {
	fixture := newEngineFixture(test)
	const condition = `{"left":{"field":"statistics.count"},"op":"gt","right":{"value":1}}`
	rows := []Day{{"2026-01-02", rule.Frame{Valid: true, Values: map[string]float64{"statistics.count": 4}}}}
	subs := make([]*Subscription, 131)
	for index := range subs {
		subs[index] = fixture.subscribe(fmt.Sprint(index), condition, "ABC")
	}
	fixture.must(fixture.ObserveDays("ABC", rows, subs[:10]...))
	fixture.must(fixture.Delete("15", subs[15].Plan.Rule.ID))
	fixture.must(fixture.ObserveDays("ABC", rows, subs...))
	if got := fixture.Stats().Alerts; got != 130 || len(fixture.alerts("15")) != 0 || len(fixture.alerts("0")) != 1 || len(fixture.alerts("130")) != 1 {
		test.Fatalf("expected once per active member, got %d", got)
	}
}

func TestNewsCursorCommitsWithAllOwners(test *testing.T) {
	fixture := newEngineFixture(test)
	first := fixture.subscribe("first", `{"news":{}}`, "ABC")
	second := fixture.subscribe("second", `{"news":{}}`, "ABC")
	stamp := second.Created
	earliest := stamp.Add(-48 * time.Hour)
	read := func(want time.Time) {
		test.Helper()
		since, err := fixture.NewsSince("ABC", earliest)
		fixture.must(err)
		if !since.Equal(want) {
			test.Fatalf("news cursor: got %s, expected %s", since, want)
		}
	}
	items := []Release{{stamp, rule.News{ID: "42", Title: "Quarterly results"}}}
	publish := func() error { return fixture.ObserveNews("ABC", stamp, items, first, second) }
	fixture.reject("INSERT ON news_cursor", publish)
	read(earliest)
	if len(fixture.alerts("first"))+len(fixture.alerts("second")) != 0 {
		test.Fatal("partial delivery after failed checkpoint")
	}
	fixture.must(publish())
	fixture.open()
	first = fixture.lookup("first", first.Plan.Rule.ID)
	second = fixture.lookup("second", second.Plan.Rule.ID)
	fixture.must(publish())
	fixture.must(fixture.ObserveNews("ABC", earliest, nil, first, second))
	read(stamp.Truncate(time.Hour).Add(-time.Hour))
	if len(fixture.alerts("first")) != 1 || len(fixture.alerts("second")) != 1 {
		test.Fatal("expected a single alert for each owner after overlap and restart")
	}
}

func TestDailyCursorAndActiveConditionSurviveRestart(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "AAPL"
	const path = "earnings.earnings.0.surprise_prc"
	const condition = `{"any":[` + aboveTen + `,{"left":{"field":"` + path + `"},"op":"gte","right":{"value":5}}]}`
	sub := fixture.subscribe("owner", condition, symbol)
	series := []Day{
		{"2026-01-02", rule.Frame{Valid: true, Price: 12, Values: map[string]float64{path: 7}}},
		{"2026-01-05", rule.Frame{Valid: true, Price: 10}},
		{"2026-01-06", rule.Frame{Valid: true, Price: 11}},
		{"2026-01-07", rule.Frame{Valid: true, Price: 11, Values: map[string]float64{path: 5}}},
		{"2026-01-08", rule.Frame{Valid: true, Price: 10}},
		{"2026-01-09", rule.Frame{Valid: true, Price: 12}},
	}
	hits := Backtest(sub.Plan, symbol, series, 4)
	if len(hits) != 2 || hits[0].Date != series[2].Date || hits[1].Date != series[5].Date {
		test.Fatalf("expected crossing on window boundary and after missing field: %+v", hits)
	}
	fixture.must(fixture.ObserveDays(symbol, series[:3], sub))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(fixture.ObserveDays(symbol, series[3:5], sub))
	fixture.reject("UPDATE ON daily", func() error { return fixture.ObserveDays(symbol, series[5:], sub) })
	if got := fixture.alerts(sub.User); len(got) != 1 || got[0].Triggered.Format(time.DateOnly) != series[2].Date {
		test.Fatalf("historical, duplicate or uncommitted daily alert: %+v", got)
	}
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(fixture.ObserveDays(symbol, series[5:], sub))
	fixture.must(fixture.ObserveDays(symbol, series, sub))
	if got := fixture.alerts(sub.User); len(got) != 2 || got[1].Triggered.Format(time.DateOnly) != series[5].Date {
		test.Fatalf("failed to resume from persisted prior candle: %+v", got)
	}
}

func TestNewsDeduplicationCommitsWithAlerts(test *testing.T) {
	fixture := newEngineFixture(test)
	sub := fixture.subscribe("owner", `{"news":{}}`, "AAPL", "MSFT")
	items := []Release{
		{sub.Created.Add(-time.Hour), rule.News{ID: "stale"}},
		{sub.Created.Add(24 * time.Hour), rule.News{ID: "future"}},
		{sub.Created, rule.News{ID: "one", Title: "First"}},
		{sub.Created, rule.News{ID: "one", Title: "Edited"}},
		{sub.Created, rule.News{ID: "two", Title: "Second"}},
	}
	fixture.reject("INSERT ON alerts", func() error { return fixture.ObserveNews("AAPL", sub.Created, items, sub) })
	fixture.must(fixture.ObserveNews("AAPL", sub.Created, items, sub))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(fixture.ObserveNews("AAPL", sub.Created, items, sub))
	fixture.must(fixture.ObserveNews("MSFT", sub.Created, items[2:3], sub))
	fixture.must(fixture.Delete(sub.User, sub.Plan.Rule.ID))
	fixture.must(fixture.ObserveNews("MSFT", sub.Created, items, sub))
	alerts := fixture.alerts(sub.User)
	if len(alerts) != 3 || alerts[0].Symbol != "AAPL" || alerts[1].Symbol != "AAPL" || alerts[2].Symbol != "MSFT" {
		test.Fatalf("expected once per fresh item and symbol: %+v", alerts)
	}
	for index, expected := range []rule.News{items[2].News, items[4].News, items[2].News} {
		var details rule.Values
		fixture.must(json.Unmarshal(alerts[index].Values, &details))
		if details.News == nil || *details.News != expected || alerts[index].Triggered != sub.Created {
			test.Fatalf("alert %d expected %+v at %s, got %+v", index, expected, sub.Created, alerts[index])
		}
	}
}
