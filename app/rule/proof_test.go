package rule

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
)

func TestProofColumnsMatchExplanation(test *testing.T) {
	const average = `{"indicator":{"name":"sma","interval":"1min","time_period":2}}`
	const signal = `{"indicator":{"name":"macd","interval":"5min","output":"macd_signal"}}`
	const expression = `{"any":[
		{"left":{"price":{}},"op":"gt","right":{"value":1e-8}},
		{"all":[
			{"left":{"price":{}},"op":"crosses_above","right":` + average + `},
			{"left":` + signal + `,"op":"crosses_below","right":{"value":-2.5}},
			{"left":` + average + `,"op":"lte","right":` + signal + `},
			{"left":{"value":1e100},"op":"gte","right":{"price":{}}},
			{"left":` + signal + `,"op":"lt","right":` + average + `}
		]}
	]}`
	plan, err := Compile(Rule{Name: "Moving averages", Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(expression)})
	if err != nil {
		test.Fatal(err)
	}
	averageKey, signalKey := plan.Indicators[0].Key, plan.Indicators[1].Key
	frames := []Frame{
		{Price: 42, Values: map[string]float64{averageKey: 10, signalKey: -5}},
		{Valid: true, Price: 1e-12},
		{Valid: true, Price: 10, Values: map[string]float64{averageKey: 10}},
		{Valid: true, Price: 10, Values: map[string]float64{averageKey: 10, signalKey: -2.5}},
		{Valid: true, Price: 11, Values: map[string]float64{averageKey: 10.1, signalKey: -3}},
		{Valid: true, Price: 1e100, Values: map[string]float64{averageKey: math.NaN(), signalKey: math.Inf(-1)}},
	}
	var buffer []byte
	for prevIndex, prev := range frames {
		for currentIndex, current := range frames {
			buffer = plan.AppendSnapshot(append(buffer[:0], `{"current":`...), current)
			buffer = plan.AppendSnapshot(append(buffer, `,"previous":`...), prev)
			buffer = plan.AppendTests(append(buffer, `,"tests":`...), prev, current)
			buffer = append(buffer, '}')
			var got Values
			if err := json.Unmarshal(buffer, &got); err != nil {
				test.Fatalf("frames %d → %d: %v: %s", prevIndex, currentIndex, err, buffer)
			}
			want := plan.Explain(prev, current)
			if !reflect.DeepEqual(got.Current, want.Current) || !reflect.DeepEqual(got.Previous, want.Previous) || !reflect.DeepEqual(got.Tests, want.Tests) {
				test.Fatalf("frames %d → %d: got %s, want %+v", prevIndex, currentIndex, buffer, want)
			}
		}
	}
}
