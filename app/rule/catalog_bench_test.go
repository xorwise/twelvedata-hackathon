package rule

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func catalogCondition(level float64) json.RawMessage {
	var branches []string
	for _, interval := range []string{"1min", "5min", "1h"} {
		study := func(name, operation string, value int) string {
			return fmt.Sprintf(`{"left":{"indicator":{"interval":%q,"name":%q}},"op":%q,"right":{"value":%d}}`, interval, name, operation, value)
		}
		branches = append(branches, fmt.Sprintf(`{"all":[%s,%s,{"any":[{"all":[%s,%s]},{"all":[%s,%s]}]},%s,%s]}`,
			study("sma", "gt", 85), study("ema", "lt", 125), study("roc", "gt", 10), study("rsi", "gt", 65),
			study("roc", "gt", -25), study("rsi", "lte", 100), study("macd", "gt", -30), study("bbands", "lt", 155)))
	}
	branches = append(branches, fmt.Sprintf(`{"left":{"price":{}},"op":"gt","right":{"value":%g}}`, level))
	return json.RawMessage(`{"all":[` + strings.Join(branches, ",") + `]}`)
}

func BenchmarkCatalog(bench *testing.B) {
	const batch = 2048
	for _, workload := range []string{"simple", "repeated", "varying"} {
		inputs := make([]Rule, batch)
		repeated := catalogCondition(110)
		for index := range inputs {
			condition := repeated
			switch workload {
			case "simple":
				condition = json.RawMessage(fmt.Sprintf(`{"left":{"price":{}},"op":"gt","right":{"value":%d}}`, index))
			case "varying":
				condition = catalogCondition(110 + float64(index)/1024)
			}
			inputs[index] = Rule{Name: fmt.Sprintf("rule-%d", index), Symbols: []string{"EVAL:HEAVY"}, Mode: "stream", Condition: condition}
		}
		bench.Run(workload+"/plain", func(bench *testing.B) {
			benchmarkPlans(bench, inputs, Compile)
		})
		bench.Run(workload+"/cached", func(bench *testing.B) {
			var compiler Compiler
			benchmarkPlans(bench, inputs, compiler.Compile)
		})
	}
}

func benchmarkPlans(bench *testing.B, inputs []Rule, compile func(Rule) (*Plan, error)) {
	plans := make([]*Plan, len(inputs))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	bench.ReportAllocs()
	index := 0
	for bench.Loop() {
		plan, err := compile(inputs[index])
		if err != nil {
			bench.Fatal(err)
		}
		plans[index] = plan
		index = (index + 1) % len(inputs)
	}
	if bench.N >= len(inputs) {
		runtime.GC()
		runtime.ReadMemStats(&after)
		bench.ReportMetric((float64(after.HeapAlloc)-float64(before.HeapAlloc))/float64(len(inputs)), "live-B/plan")
	}
	runtime.KeepAlive(compile)
	runtime.KeepAlive(plans)
	runtime.KeepAlive(inputs)
}
