package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const surprisePath = "earnings.earnings.0.surprise_prc"

func TestDailyRefreshRearmsAndCommitsOnce(test *testing.T) {
	fixture := newEngineFixture(test)
	sub := fixture.subscribe("owner", `{"left":{"field":"`+surprisePath+`"},"op":"gte","right":{"value":0}}`, "ABC")
	const date = "2026-01-02"
	observe := func(value float64) error {
		frame := rule.Frame{Valid: true, Price: 11, Values: map[string]float64{surprisePath: value}}
		return fixture.ObserveDays("ABC", []Day{{date, frame}}, sub)
	}
	fixture.must(observe(-2))
	fixture.reject("UPDATE ON daily", func() error { return observe(6) })
	if len(fixture.alerts(sub.User)) != 0 || fixture.Stats().Alerts != 0 {
		test.Fatal("failed daily refresh published an alert")
	}
	fixture.must(observe(6))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	_, err := fixture.db.Exec(`CREATE TRIGGER no_rewrite BEFORE UPDATE ON daily BEGIN SELECT RAISE(ABORT, 'unexpected rewrite'); END`)
	fixture.must(err)
	fixture.must(observe(6))
	fixture.must(fixture.ObserveDays("ABC", []Day{{"2026-01-01", rule.Frame{Valid: true}}}, sub))
	_, err = fixture.db.Exec(`DROP TRIGGER no_rewrite`)
	fixture.must(err)
	fixture.must(observe(7))
	fixture.must(fixture.ObserveDays("ABC", []Day{{date, rule.Frame{Valid: true, Price: 11}}}, sub))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fixture.must(observe(0))
	fixture.must(observe(0))
	alerts := fixture.alerts(sub.User)
	if len(alerts) != 2 {
		test.Fatalf("expected two activations separated by a missing field, got %d", len(alerts))
	}
	for index, expected := range []float64{6, 0} {
		var values rule.Values
		fixture.must(json.Unmarshal(alerts[index].Values, &values))
		if alerts[index].Triggered.Format(time.DateOnly) != date || values.Current[surprisePath] != expected {
			test.Fatalf("wrong candle or field in alert: %+v", alerts[index])
		}
	}
}

func TestDailyRefreshKeepsCandleCrossAndUsesCurrentFields(test *testing.T) {
	fixture := newEngineFixture(test)
	const falling = `{"left":{"indicator":{"name":"sma","interval":"1day"}},"op":"crosses_below","right":{"value":20}}`
	const condition = `{"all":[` + aboveTen + `,` + falling + `,{"left":{"field":"` + surprisePath + `"},"op":"gt","right":{"value":0}}]}`
	sub := fixture.subscribe("owner", condition, "ABC")
	indicator := sub.Plan.Indicators[0].Key
	fieldCross := fixture.subscribe("other", `{"left":{"field":"`+surprisePath+`"},"op":"crosses_above","right":{"value":0}}`, "ABC")
	rows := []Day{
		{"2026-01-01", rule.Frame{Valid: true, Price: 10, Values: map[string]float64{surprisePath: -2, indicator: 20}}},
		{"2026-01-02", rule.Frame{Valid: true, Price: 11, Values: map[string]float64{surprisePath: -2, indicator: 19}}},
	}
	fixture.must(fixture.ObserveDays("ABC", rows, sub, fieldCross))
	fixture.open()
	sub = fixture.lookup(sub.User, sub.Plan.Rule.ID)
	fieldCross = fixture.lookup(fieldCross.User, fieldCross.Plan.Rule.ID)
	for _, value := range []float64{6, 6, 7, -2, 6} {
		rows[1].Frame.Values[surprisePath] = value
		fixture.must(fixture.ObserveDays("ABC", rows[1:], sub, fieldCross))
	}
	alerts := fixture.alerts(sub.User)
	if len(alerts) != 2 || len(fixture.alerts(fieldCross.User)) != 0 {
		test.Fatalf("expected two gated price crosses and no poll-to-poll cross, got %d and %d", len(alerts), len(fixture.alerts(fieldCross.User)))
	}
	var values rule.Values
	fixture.must(json.Unmarshal(alerts[0].Values, &values))
	if values.Previous["price"] != float64(10) || values.Price != 11 || values.Previous[surprisePath] != float64(6) {
		test.Fatalf("expected prior close with the current field, got %+v", values)
	}
	if rows[0].Frame.Values[surprisePath] != -2 {
		test.Fatal("overwrote the caller's historical field")
	}
}

func TestDailyRefreshLegacyFrameAndNextClose(test *testing.T) {
	fixture := newEngineFixture(test)
	sub := fixture.subscribe("owner", `{"left":{"price":{}},"op":"crosses_above","right":{"field":"statistics.level"}}`, "ABC")
	legacy := []byte(`{"valid":true,"price":11,"values":{"statistics.level":12}}`)
	_, err := fixture.db.Exec(`INSERT INTO daily(rule_id,symbol,date,active,frame) VALUES(?,?,?,?,?)`, sub.Plan.Rule.ID, "ABC", "2026-01-02", false, legacy)
	fixture.must(err)
	rows := []Day{
		{"2026-01-01", rule.Frame{Valid: true, Price: 10, Values: map[string]float64{"statistics.level": 10}}},
		{"2026-01-02", rule.Frame{Valid: true, Price: 11, Values: map[string]float64{"statistics.level": 10}}},
	}
	fixture.must(fixture.ObserveDays("ABC", rows, sub))
	rows[1].Frame.Values["statistics.level"] = 12
	fixture.must(fixture.ObserveDays("ABC", rows[1:], sub))
	rows[1].Date = "2026-01-05"
	rows[1].Frame.Values["statistics.level"] = 10
	fixture.must(fixture.ObserveDays("ABC", rows[1:], sub))
	alerts := fixture.alerts(sub.User)
	if len(alerts) != 1 || alerts[0].Triggered.Format(time.DateOnly) != "2026-01-02" {
		test.Fatalf("expected only the real 10 to 11 crossing, got %+v", alerts)
	}
}
