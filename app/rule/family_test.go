package rule

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

func TestFrameMatchAndEvidenceAcrossFamilies(test *testing.T) {
	compile := func(expression string) *Plan {
		test.Helper()
		plan, err := Compile(Rule{Name: "test", Symbols: []string{"AAA"}, Condition: json.RawMessage(expression)})
		if err != nil {
			test.Fatal(err)
		}
		return plan
	}
	const price = `{"price":{}}`
	const residual = `{"any":[{"left":{"indicator":{"name":"rsi","interval":"1min"}},"op":"lt","right":{"value":70}},{"left":{"price":{}},"op":"crosses_above","right":{"value":8}}]}`
	var plans []*Plan
	for _, operation := range []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"} {
		for _, reversed := range []bool{false, true} {
			var familyHead *Plan
			for _, level := range []float64{1e-9, -1.125, 9.5, 10, 10.321, 99.76543, 1e99, 70, 8} {
				left, right := price, fmt.Sprintf(`{"value":%g}`, level)
				if reversed {
					left, right = right, left
				}
				gate := fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, operation, right)
				plan := compile(`{"all":[` + residual + `,{"all":[` + gate + `]},` + residual + `]}`)
				if familyHead == nil {
					familyHead = plan
				}
				if plan.sameFamily(familyHead) != (level != 70 && level != 8) {
					test.Fatalf("incorrect role for level %g", level)
				}
				plans = append(plans, plan, plan)
			}
		}
	}
	key := plans[0].Indicators[0].Key
	plans = append(plans, compile(`{"left":{"price":{}},"op":"gt","right":{"value":5}}`), compile(`{"left":{"field":"quote.close"},"op":"gt","right":{"value":5}}`))
	frames := []Frame{{}, {Valid: true, Price: 8}, {Valid: true, Price: 10, Values: map[string]float64{key: 65}}, {Valid: true, Price: 100, Values: map[string]float64{key: 88, "quote.close": 9}}}
	random := rand.New(rand.NewPCG(123, 456))
	var proof Evidence
	for range 2 {
		for _, previous := range frames {
			for _, current := range frames {
				memo := FrameMatch{Previous: previous, Current: current}
				proof.Reset(previous, current)
				for _, plan := range plans {
					if memo.Match(plan) != plan.Match(previous, current) {
						test.Fatalf("match diverged for %s", plan.Rule.Condition)
					}
					columns := proof.Columns(plan)
					var got Values
					for index, column := range []any{&got.Current, &got.Previous, &got.Tests} {
						if err := json.Unmarshal(columns[index], column); err != nil {
							test.Fatalf("invalid column %d: %s (%v)", index, columns[index], err)
						}
					}
					want := plan.Explain(previous, current)
					if !reflect.DeepEqual(got.Current, want.Current) || !reflect.DeepEqual(got.Previous, want.Previous) || !reflect.DeepEqual(got.Tests, want.Tests) {
						test.Fatalf("evidence diverged for %s: got %+v, want %+v", plan.Rule.Condition, got, want)
					}
				}
			}
		}
		random.Shuffle(len(plans), func(left, right int) { plans[left], plans[right] = plans[right], plans[left] })
	}
}
