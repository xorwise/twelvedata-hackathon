package engine

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestBatchLimitsRollbackEvenAfterFirstFlush(test *testing.T) {
	const symbol = "EVAL:LIMIT"
	for _, kind := range []string{"symbols", "alerts", "evidence", "work"} {
		test.Run(kind, func(test *testing.T) {
			fixture := newEngineFixture(test)
			sub := fixture.subscribe("user", `{"all":[`+aboveTen+`]}`, symbol)
			fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 0, 9)}))
			before := fixture.Stats()
			limits := batchLimits{symbols: 2, alerts: 10, evidence: 1 << 20, work: 100}
			switch kind {
			case "symbols":
				limits.symbols = 1
			case "alerts":
				limits.alerts = 2
			case "evidence":
				limits.evidence = 450
			case "work":
				limits.work = 8
			}
			batch := []Tick{tickAt(symbol, 1, 11), tickAt(symbol, 2, 9), tickAt(symbol, 3, 11), tickAt(symbol, 4, 9), tickAt(symbol, 5, 11), tickAt("EVAL:OTHER", time.Hour, 9)}
			err := fixture.apply(Eval, batch, limits, nil, nil)
			if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), kind) || fixture.Stats() != before {
				test.Fatalf("expected isolated rejection for %s: %v, stats=%+v", kind, err, fixture.Stats())
			}
			trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 8)
			fixture.must(err)
			if len(trace.Frames) != 1 || trace.Observed != 1 {
				test.Fatal("uncommitted event on decision tape")
			}
			fixture.open()
			if len(fixture.alerts(sub.User)) != 0 {
				test.Fatal("partial inbox after rejected request")
			}
			fixture.must(fixture.Apply(Eval, []Tick{tickAt("EVAL:OTHER", 0, 9), tickAt(symbol, 1, 11)}))
			if len(fixture.alerts(sub.User)) != 1 {
				test.Fatal("rejection advanced the execution state")
			}
		})
	}
}
