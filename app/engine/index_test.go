package engine

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type naiveRule struct {
	sub      *Subscription
	previous map[string]rule.Frame
	active   map[string]bool
}

func (entry *naiveRule) observe(tick Tick) (rule.Frame, bool) {
	if !slices.Contains(entry.sub.Plan.Rule.Symbols, tick.Symbol) {
		return rule.Frame{}, false
	}
	previous := entry.previous[tick.Symbol]
	current := rule.Frame{Valid: true, Price: tick.Price}
	match := entry.sub.Plan.Match(previous, current)
	fired := match && !entry.active[tick.Symbol]
	entry.previous[tick.Symbol], entry.active[tick.Symbol] = current, match
	return previous, fired
}

func indexedConditions() []string {
	comparison := func(op string, level int, reverse bool) string {
		left, right := `{"price":{}}`, fmt.Sprintf(`{"value":%d}`, level)
		if reverse {
			left, right = right, left
		}
		return fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, op, right)
	}
	var conditions []string
	for _, op := range []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"} {
		conditions = append(conditions, comparison(op, 10, false), comparison(op, 10, true))
	}
	below := comparison("crosses_below", 10, false)
	between := fmt.Sprintf(`{"all":[%s,%s]}`, comparison("gt", 9, false), comparison("lt", 11, false))
	return append(conditions,
		comparison("lte", 9, false), comparison("gte", 11, false), between,
		fmt.Sprintf(`{"any":[%s,%s]}`, aboveTen, below),
		fmt.Sprintf(`{"any":[%s,%s]}`, aboveTen, comparison("gte", 12, false)),
		fmt.Sprintf(`{"all":[%s,{"any":[%s,%s]}]}`, comparison("lte", 12, false), between, below),
	)
}

func TestGroupedIndexMatchesPerRuleEdges(test *testing.T) {
	fixture := newEngineFixture(test)
	random := rand.New(rand.NewPCG(1234, 5678))
	conditions := indexedConditions()
	owners := []string{"alice", "bob", "carol"}
	symbols := []string{"EVAL:A", "EVAL:B"}
	var subscriptions []naiveRule
	add := func(owner, condition string, watch []string) {
		sub := fixture.subscribe(owner, condition, watch...)
		subscriptions = append(subscriptions, naiveRule{sub, make(map[string]rule.Frame), make(map[string]bool)})
	}
	type firing struct {
		owner, id, symbol string
		at                time.Time
	}
	expected := make(map[firing]rule.Frame)
	prefix := []float64{10, 11, 9, 10, 10, 11, 12, 12, 10, 9, 11}
	for step := range 48 {
		if step < len(owners) {
			for _, condition := range conditions {
				add(owners[step], condition, symbols)
			}
		} else {
			watch := symbols
			if random.IntN(2) == 0 {
				watch = []string{symbols[random.IntN(len(symbols))]}
			}
			add(owners[random.IntN(len(owners))], conditions[random.IntN(len(conditions))], watch)
		}
		if step > len(prefix) && step%2 == 0 {
			index := random.IntN(len(subscriptions))
			sub := subscriptions[index].sub
			fixture.must(fixture.Delete(sub.User, sub.Plan.Rule.ID))
			subscriptions = slices.Delete(subscriptions, index, index+1)
		}
		if step == 2 || step == 24 {
			fixture.open()
		}
		price := float64(8 + random.IntN(5))
		if step < len(prefix) {
			price = prefix[step]
		}
		offset := time.Duration(step) * time.Second
		batch := []Tick{tickAt(symbols[0], offset, price)}
		if step%3 != 0 {
			batch = append(batch, tickAt(symbols[1], offset, float64(8+random.IntN(5))))
		}
		for _, tick := range batch {
			for index := range subscriptions {
				entry := &subscriptions[index]
				if previous, fired := entry.observe(tick); fired {
					key := firing{entry.sub.User, entry.sub.Plan.Rule.ID, tick.Symbol, tick.Time}
					expected[key] = previous
				}
			}
		}
		fixture.must(fixture.Apply(Eval, batch))
	}
	for _, owner := range owners {
		for _, alert := range fixture.alerts(owner) {
			key := firing{owner, alert.RuleID, alert.Symbol, alert.Triggered}
			previous, found := expected[key]
			if !found {
				test.Fatalf("extra or duplicate firing %+v: %s", key, alert.Values)
			}
			delete(expected, key)
			var details rule.Values
			fixture.must(json.Unmarshal(alert.Values, &details))
			var wantPrice any
			if previous.Valid {
				wantPrice = previous.Price
			}
			if details.Name != owner || details.Previous["price"] != wantPrice {
				test.Fatalf("firing %+v: expected owner %s, previous %v; got %s", key, owner, wantPrice, alert.Values)
			}
		}
	}
	for missing := range expected {
		test.Fatalf("missing %d firings, including %+v", len(expected), missing)
	}
}
