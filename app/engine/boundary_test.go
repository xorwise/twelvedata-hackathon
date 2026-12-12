package engine

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type boundaryCase struct {
	condition string
	match     func(previous, price float64) bool
}

func boundaryCases(levels ...float64) []boundaryCase {
	var cases []boundaryCase
	for _, level := range levels {
		pair := func(op, inverse string, match func(float64, float64) bool) {
			cases = append(cases,
				boundaryCase{fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":%g}}`, op, level), match},
				boundaryCase{fmt.Sprintf(`{"left":{"value":%g},"op":%q,"right":{"price":{}}}`, level, inverse), match},
			)
		}
		pair("gt", "lt", func(_, price float64) bool { return price > level })
		pair("gte", "lte", func(_, price float64) bool { return price >= level })
		pair("lt", "gt", func(_, price float64) bool { return price < level })
		pair("lte", "gte", func(_, price float64) bool { return price <= level })
		pair("crosses_above", "crosses_below", func(prev, price float64) bool { return prev > 0 && prev <= level && price > level })
		pair("crosses_below", "crosses_above", func(prev, price float64) bool { return prev >= level && price < level })
	}
	const optional = `{"any":[{"left":{"price":{}},"op":"lt","right":{"value":0}},{"left":{"value":2},"op":"gt","right":{"value":1}}]}`
	for _, leaf := range cases {
		cases = append(cases, boundaryCase{`{"all":[` + optional + `,{"all":[` + leaf.condition + `]}]}`, leaf.match})
	}
	const belowTen = `{"left":{"value":10},"op":"crosses_above","right":{"price":{}}}`
	const either = `{"any":[` + aboveTen + `,` + belowTen + `]}`
	return append(cases,
		boundaryCase{`{"all":[` + either + `,` + aboveTen + `]}`, func(prev, price float64) bool { return prev > 0 && prev <= 10 && price > 10 }},
		boundaryCase{either, func(prev, price float64) bool {
			return prev > 0 && prev <= 10 && price > 10 || prev >= 10 && price < 10
		}},
	)
}

func TestDirectionalBoundarySweep(test *testing.T) {
	const symbol = "EVAL:SWEEP"
	fixture := newEngineFixture(test)
	random := rand.New(rand.NewPCG(73, 91))
	type member struct {
		boundaryCase
		owner, id, name string
		previous        float64
		active          bool
	}
	type receipt struct {
		owner, id, name, condition string
		Tick
		previous any
	}
	var members []*member
	expected := make(map[receipt]int)
	register := func(owner string, levels ...float64) {
		cases := boundaryCases(levels...)
		for _, index := range random.Perm(len(cases)) {
			name := fmt.Sprintf("%s-%d", owner, len(members))
			id, err := fixture.Create(owner, rule.Rule{Name: name, Symbols: []string{symbol}, Condition: json.RawMessage(cases[index].condition)})
			fixture.must(err)
			members = append(members, &member{boundaryCase: cases[index], owner: owner, id: id, name: name})
		}
	}
	apply := func(offset time.Duration, prices ...float64) {
		var batch []Tick
		for _, price := range prices {
			tick := tickAt(symbol, offset, price)
			batch = append(batch, tick)
			for _, entry := range members {
				match := entry.match(entry.previous, price)
				if match && !entry.active {
					var previous any
					if entry.previous > 0 {
						previous = entry.previous
					}
					expected[receipt{entry.owner, entry.id, entry.name, entry.condition, tick, previous}]++
				}
				entry.previous, entry.active = price, match
			}
		}
		fixture.must(fixture.Apply(Eval, batch))
	}

	register("early", 9, 10, 11)
	early := len(members)
	apply(0, 10, 9, 8, 9, 10, 11, 12, 11, 10, 9, 8)
	register("late", 10, 8.5)
	fixture.open()
	apply(0, 12, 8, 12)
	register("late", 10)
	apply(1, 12, 10, 12, 10, 12, 9, 11, 9, 11)
	for _, entry := range members[:early] {
		fixture.must(fixture.Delete(entry.owner, entry.id))
	}
	members = members[early:]
	apply(2, 8, 8.5, 10, 12, 10)
	fixture.open()
	apply(2, 9, 11, 9, 11, 8.5, 8)

	seen := make(map[string]bool)
	for _, owner := range []string{"early", "late"} {
		for _, alert := range fixture.alerts(owner) {
			var values rule.Values
			fixture.must(json.Unmarshal(alert.Values, &values))
			previous, present := values.Previous["price"]
			tick := Tick{Symbol: alert.Symbol, Time: alert.Triggered, Price: values.Price}
			got := receipt{owner, alert.RuleID, values.Name, string(values.Condition), tick, previous}
			if !present || values.Current["price"] != values.Price || alert.ID == "" || seen[alert.ID] || alert.Detected.IsZero() || expected[got] == 0 {
				test.Fatalf("unexpected receipt %q: %+v, evidence: %s", alert.ID, got, alert.Values)
			}
			seen[alert.ID] = true
			expected[got]--
		}
	}
	for missing, count := range expected {
		if count != 0 {
			test.Fatalf("missing %d copies of %+v", count, missing)
		}
	}
}
