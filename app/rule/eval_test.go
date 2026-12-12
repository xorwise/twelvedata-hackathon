package rule

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestFiringEqualsExplanation(test *testing.T) {
	const price = `{"price":{}}`
	for _, value := range []string{"-1", "0", "1e-8", "2.03", "1e10", "1e99"} {
		constant := `{"value":` + value + `}`
		for _, pair := range [][2]string{{price, constant}, {constant, price}} {
			for _, op := range []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"} {
				expression := fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, pair[0], op, pair[1])
				plan, err := Compile(Rule{Name: "Line\n\t\"value\" <>& 日本語", Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(expression)})
				if err != nil {
					test.Fatal(err)
				}
				gate, ok := plan.Gate()
				if !ok {
					test.Fatal("not a price gate")
				}
				level := gate.Level
				for _, prev := range []Frame{{}, {Valid: true, Price: level}, {Valid: true, Price: 1e-12}, {Valid: true, Price: 1e100}} {
					for _, priceNow := range []float64{1e-12, 2.03, 1e100} {
						current := Frame{Valid: true, Price: priceNow}
						if !plan.Match(prev, current) {
							continue
						}
						got, err := gate.AppendFiring([]byte("prefix"), plan.Rule.Name, prev, current)
						var details Values
						if err != nil || string(got[:6]) != "prefix" || json.Unmarshal(got[6:], &details) != nil || !reflect.DeepEqual(details, plan.Explain(prev, current)) {
							test.Fatalf("mismatched evidence for %s: %s (%v)", expression, got, err)
						}
					}
				}
			}
		}
	}
}
