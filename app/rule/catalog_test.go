package rule

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestCatalogPlanIsolation(test *testing.T) {
	var compiler Compiler
	input := Rule{ID: "first", Name: "one", Symbols: []string{"AAA"}, Condition: catalogCondition(110)}
	first, err := compiler.Compile(input)
	if err != nil {
		test.Fatal(err)
	}
	if first.Size() != 38 || len(first.Indicators) != 18 || len(compiler.studies.entries) != 18 {
		test.Fatal("expected 38 nodes and 18 distinct studies")
	}
	input.Condition[0] = '['
	input.Symbols[0] = "MUTATED"
	if first.Rule.Condition[0] != '{' || first.Rule.Symbols[0] != "AAA" {
		test.Fatal("plan retained caller slices")
	}
	input = Rule{ID: "second", Name: " two ", Symbols: []string{"bbb", "BBB", "EVAL:case"}, Condition: catalogCondition(110)}
	second, err := compiler.Compile(input)
	if err != nil {
		test.Fatal(err)
	}
	if first == second || &first.nodes[0] != &second.nodes[0] || &first.operands[0] != &second.operands[0] || first.family != second.family {
		test.Fatal("expected distinct plans sharing immutable compilation data")
	}
	first.Rule.Condition[0] = '['
	first.Indicators[0].Params["time_period"] = "700"
	first.Indicators[0].Key = "changed"
	want, err := Compile(input)
	if err != nil || !reflect.DeepEqual(second, want) {
		test.Fatalf("cached result differs from plain compilation: %v", err)
	}
	for _, cached := range compiler.plans.entries {
		if cached.Rule.ID != "" || cached.Rule.Name != "" || cached.Rule.Symbols != nil {
			test.Fatal("cached condition retained subscription data")
		}
	}
	input.Condition = catalogCondition(111)
	third, err := compiler.Compile(input)
	if err != nil || third.Hash == second.Hash || !third.sameFamily(second) || third.gate.Level != 111 || len(compiler.studies.entries) != 18 {
		test.Fatalf("threshold variation lost its identity or family: %v", err)
	}
	want, err = Compile(input)
	if err != nil || !reflect.DeepEqual(third, want) {
		test.Fatalf("shared studies changed the compiled condition: %v", err)
	}
}

func TestCatalogValidation(test *testing.T) {
	var compiler Compiler
	input := Rule{Name: "test", Symbols: []string{"AAA"}, Condition: catalogCondition(110)}
	if _, err := compiler.Compile(input); err != nil {
		test.Fatal(err)
	}
	for name, invalidate := range map[string]func(*Rule){
		"name":    func(input *Rule) { input.Name = " " },
		"symbols": func(input *Rule) { input.Symbols = []string{"AAA", "?"} },
		"daily":   func(input *Rule) { input.Mode = "daily" },
		"news":    func(input *Rule) { input.Mode = "news" },
		"invalid": func(input *Rule) { input.Mode = "unknown" },
		"interval": func(input *Rule) {
			input.Condition = json.RawMessage(strings.Replace(string(input.Condition), `"1min"`, `"1day"`, 1))
		},
		"indicator": func(input *Rule) {
			input.Condition = json.RawMessage(strings.Replace(string(input.Condition), `"sma"`, `"sma","time_period":0`, 1))
		},
	} {
		test.Run(name, func(test *testing.T) {
			invalid := input
			invalidate(&invalid)
			_, want := Compile(invalid)
			_, got := compiler.Compile(invalid)
			if want == nil || got == nil || got.Error() != want.Error() {
				test.Fatalf("got %v, want validation error %v", got, want)
			}
		})
	}
	if len(compiler.plans.entries) != 1 {
		test.Fatal("unexpected cached condition after validation failures")
	}
}

func TestCatalogSubmissionValidation(test *testing.T) {
	var compiler Compiler
	padding := strings.Repeat(" ", minCatalogCondition)
	input := Rule{Name: "test", Symbols: []string{"AAA"}, Mode: "daily", Condition: json.RawMessage(padding + `{"all":[{"left":{"indicator":{"name":"macd","interval":"1day","output":"signal"}},"op":"gt","right":{"value":0}}]}`)}
	if _, err := compiler.Compile(input); err != nil {
		test.Fatal(err)
	}
	if len(compiler.plans.entries) != 1 || len(compiler.studies.entries) != 1 {
		test.Fatal("expected both restored condition and indicator to be cached")
	}
	if _, err := compiler.Compile(input.ForSubmission()); err == nil || !strings.Contains(err.Error(), "macd_signal") {
		test.Fatalf("cached legacy selector bypassed submission validation: %v", err)
	}
	input.Condition = json.RawMessage(strings.Replace(string(input.Condition), `"signal"`, `"macd_signal"`, 1))
	if _, err := compiler.Compile(input.ForSubmission()); err != nil {
		test.Fatal(err)
	}
	input.Symbols = []string{"AAA", "EVAL:A"}
	if _, err := compiler.Compile(input.ForSubmission()); err == nil || !strings.Contains(err.Error(), "symbols[1]") {
		test.Fatalf("cached daily condition bypassed symbol validation: %v", err)
	}
	if _, err := compiler.Compile(input); err != nil {
		test.Fatalf("legacy daily restore failed: %v", err)
	}
}

func TestCatalogModeAndDailyInputs(test *testing.T) {
	var compiler Compiler
	padding := strings.Repeat(" ", minCatalogCondition)
	input := Rule{Name: "test", Symbols: []string{"AAA"}, Condition: json.RawMessage(padding + `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":42}}]}`)}
	for _, mode := range []string{"daily", "", "stream", "daily"} {
		input.Mode = mode
		got, err := compiler.Compile(input)
		want, plainErr := Compile(input)
		if err != nil || plainErr != nil || !reflect.DeepEqual(got, want) {
			test.Fatalf("mode %q produced incompatible plan: %v, %v", mode, err, plainErr)
		}
	}
	input.Condition = json.RawMessage(padding + `{"all":[{"left":{"field":"Quote.close"},"op":"gt","right":{"indicator":{"interval":"1day","name":"sma"}}}]}`)
	first, err := compiler.Compile(input)
	if err != nil {
		test.Fatal(err)
	}
	first.Fields[0] = "changed"
	second, err := compiler.Compile(input)
	want, plainErr := Compile(input)
	if err != nil || plainErr != nil || !reflect.DeepEqual(second, want) {
		test.Fatalf("daily inputs changed: %v, %v", err, plainErr)
	}
}

func TestCatalogBounds(test *testing.T) {
	var compiler Compiler
	input := Rule{Name: "test", Symbols: []string{"AAA"}}
	large := strings.Repeat("x", 200)
	for _, condition := range []string{
		`{"left":{"price":{}},"op":"gt","right":{"value":110}}`,
		strings.Repeat(" ", maxCatalogCondition) + string(catalogCondition(110)),
		fmt.Sprintf(`{"all":[{"left":{"indicator":{"interval":"1day","name":"custom","foo":%q,"bar":%q,"baz":%q}},"op":"gt","right":{"value":0}}]}`, large, large, large),
	} {
		input.Condition = json.RawMessage(condition)
		if _, err := compiler.Compile(input); err != nil {
			test.Fatal(err)
		}
		if len(compiler.plans.entries) != 0 || len(compiler.studies.entries) != 0 {
			test.Fatal("cached simple or oversized input")
		}
	}
	for index := range 2 * maxCatalogEntries {
		input.Condition = json.RawMessage(strings.Repeat(" ", minCatalogCondition) + fmt.Sprintf(`{"all":[{"left":{"indicator":{"interval":"1min","name":"ema","time_period":%d}},"op":"gt","right":{"value":0}}]}`, index+1))
		if _, err := compiler.Compile(input); err != nil {
			test.Fatal(err)
		}
		if len(compiler.plans.entries) > maxCatalogEntries || len(compiler.studies.entries) > maxCatalogEntries {
			test.Fatal("catalog exceeded capacity")
		}
	}
}

func TestCatalogConcurrent(test *testing.T) {
	var compiler Compiler
	var workers sync.WaitGroup
	for worker := range 8 {
		workers.Go(func() {
			for index := range 50 {
				level := 110
				if index%2 == 1 {
					level += worker*50 + index
				}
				name := fmt.Sprintf("owner-%d-%d", worker, index)
				input := Rule{ID: name, Name: name, Symbols: []string{name}, Condition: catalogCondition(float64(level))}
				plan, err := compiler.Compile(input)
				if err != nil || plan.Rule.ID != name || plan.Rule.Name != name || plan.Rule.Symbols[0] != strings.ToUpper(name) || plan.gate.Level != float64(level) || plan.Indicators[0].Params["time_period"] != "9" {
					test.Errorf("invalid plan for %s: %v", name, err)
					return
				}
				plan.Indicators[0].Params["time_period"] = "mutated"
				plan.Rule.Condition[0] = '['
			}
		})
	}
	workers.Wait()
}
