package engine

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestTraceReconstructsBirthAndIgnoresRollbacks(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:Tail"
	const condition = `{"any":[` + aboveTen + `,{"left":{"price":{}},"op":"gte","right":{"value":12}}]}`
	first := fixture.subscribe("first", condition, symbol)
	initial := tickAt(symbol, 0, 10)
	fixture.must(fixture.Apply(Eval, []Tick{initial}))
	second := fixture.subscribe("other", condition, symbol)
	ticks := []Tick{tickAt(symbol, 1, 11), tickAt(symbol, 1, 12), tickAt(symbol, 1, 12), tickAt(symbol, 1, 9), tickAt(symbol, 2, 11)}
	fixture.must(fixture.Apply(Eval, ticks))
	fixture.reject("UPDATE ON snapshots", func() error { return fixture.Apply(Eval, []Tick{tickAt(symbol, 3, 5)}) })
	for _, sub := range []*Subscription{first, second} {
		want := ticks
		if sub == first {
			want = append([]Tick{initial}, ticks...)
		}
		frames, err := Replay(sub.Plan, want)
		fixture.must(err)
		result, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 256)
		fixture.must(err)
		for index, frame := range result.Frames {
			if frame.EvaluatedAt.IsZero() || frame.Actual != nil {
				test.Fatal("expected actual evaluation time without a comparison")
			}
			frames[index].EvaluatedAt = frame.EvaluatedAt
		}
		if !reflect.DeepEqual(frames, result.Frames) || int(result.Observed) != len(want) {
			test.Fatalf("incorrect trace for %s: %+v", sub.User, result)
		}
	}
	fixture.open()
	result, err := fixture.Trace(first.User, first.Plan.Rule.ID, symbol, 256)
	fixture.must(err)
	if len(result.Frames) != 0 || result.Observed != 6 || len(fixture.alerts(first.User)) != 2 {
		test.Fatal("decision tape must be ephemeral, counters and alerts durable")
	}
	fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 3, 12)}))
	result, err = fixture.Trace(first.User, first.Plan.Rule.ID, symbol, 256)
	fixture.must(err)
	if len(result.Frames) != 1 || result.Frames[0].Fired || !result.Frames[0].Match || result.Frames[0].Values.Previous["price"] != 11.0 {
		test.Fatal("missing pre-restart edge state")
	}
}

func TestCompareAnchorsFrozenTicksAndBothPreviousFrames(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:Fork"
	sub := fixture.subscribe("owner", aboveTen, symbol)
	var ticks []Tick
	for _, price := range []float64{8, 10, 11, 12, 8, 11} {
		ticks = append(ticks, tickAt(symbol, 0, price))
	}
	fixture.must(fixture.Apply(Eval, ticks[:4]))
	frozen, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 2)
	fixture.must(err)
	fixture.must(fixture.Apply(Eval, ticks[4:]))
	before := fixture.Stats()
	input := Experiment{Symbol: symbol, Limit: len(frozen.Frames), Observed: frozen.Observed, Condition: json.RawMessage(`{"left":{"price":{}},"op":"gte","right":{"value":10}}`)}
	compare := func() (Trace, error) { return fixture.Compare(sub.User, sub.Plan.Rule.ID, input) }
	result, err := compare()
	fixture.must(err)
	if result.Observed != 4 || len(result.Frames) != 2 || result.Frames[0].Price != 11 || result.Frames[1].Price != 12 {
		test.Fatal("new ticks shifted the frozen window")
	}
	for index, frame := range result.Frames {
		original := frozen.Frames[index]
		if frame.Actual == nil || original.Fired != frame.Actual.Fired || original.Match != frame.Actual.Match || original.EvaluatedAt != frame.EvaluatedAt || frame.Fired || !frame.Match {
			test.Fatalf("expected a held level alongside the original crossing, got %+v", frame)
		}
	}
	if !result.Frames[0].Actual.Fired || fixture.Stats() != before || len(fixture.alerts(sub.User)) != 2 {
		test.Fatal("comparison altered production decisions")
	}
	input.Condition = json.RawMessage(smaAtLeast("1min", 2, 5))
	if _, err := compare(); !errors.Is(err, ErrInvalid) {
		test.Fatal("invented an indicator the original rule did not track")
	}
	input.Condition = sub.Plan.Rule.Condition
	fixture.open()
	if _, err := compare(); !errors.Is(err, ErrInvalid) {
		test.Fatal("accepted an expired recording")
	}
}

func TestRecorderEvictsWithoutAliasingOtherSymbols(test *testing.T) {
	var recording tape
	var first, other book
	entry := pending{index: &first, item: observation{current: rule.Frame{Price: 1}}}
	recording.publish([]pending{entry})
	firstPage := recording.pages[0]
	if firstPage == nil || recording.pages[1] != nil {
		test.Fatal("expected lazy allocation of exactly one page")
	}
	entry.index = &other
	for seq := 1; seq <= maxSamples+2; seq++ {
		entry.item.current.Price = float64(seq)
		recording.publish([]pending{entry})
	}
	if recording.pages[0] != firstPage || recording.next-recording.oldest != maxSamples || len(recording.recent(first.tail, 10)) != 0 {
		test.Fatal("stale ring pointer leaked another symbol")
	}
	rows := recording.recent(other.tail, maxSamples)
	if rows[0].current.Price != 3 || rows[len(rows)-1].current.Price != maxSamples+2 {
		test.Fatal("incorrect eviction order")
	}
}

func TestRecorderReusesScratchWithoutRetainingOrLosingFrames(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:Tracked"
	sub := fixture.subscribe("owner", aboveTen, symbol)
	fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 0, 8), tickAt(symbol, 1, 11)}))
	first := &fixture.recorder.scratch[:2][0]
	fixture.reject("UPDATE ON snapshots", func() error {
		return fixture.Apply(Eval, []Tick{tickAt(symbol, 2, 8), tickAt(symbol, 3, 11)})
	})
	checkClear := func() {
		test.Helper()
		for _, entry := range fixture.recorder.scratch[:cap(fixture.recorder.scratch)] {
			if !reflect.DeepEqual(entry, pending{}) {
				test.Fatal("staging buffer retained a committed or rolled-back observation")
			}
		}
	}
	checkClear()
	fixture.must(fixture.Apply(Eval, []Tick{tickAt("EVAL:Other", 0, 12), tickAt(symbol, 2, 10)}))
	checkClear()
	trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 8)
	fixture.must(err)
	if &fixture.recorder.scratch[:2][0] != first || len(trace.Frames) != 3 || !trace.Frames[1].Fired {
		test.Fatal("a watermark-only tick interrupted committed history or prevented buffer reuse")
	}
}

func TestLiveColdStartRespectsFirstTickAfterRestart(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "BTC/USD"
	sub := fixture.subscribe("owner", smaAtLeast("1min", 2, 5), symbol)
	first := tickAt(symbol, 0, 10)
	start := first.Time.Unix()
	bars := []Bar{{start - 120, 4}, {start - 60, 6}, {start, 999}, {start + 60, 999}}
	fixture.must(fixture.Warm(symbol, sub.Plan.Indicators, bars))
	fixture.open()
	fixture.must(fixture.Apply(WebSocket, []Tick{first, tickAt(symbol, time.Minute, 20)}))
	fixture.checkSMA(sub, 5, first)
	result, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 1)
	fixture.must(err)
	if result.Frames[0].Values.Current[sub.Plan.Indicators[0].Key] != 8.0 {
		test.Fatal("REST warm-up used an open candle or double-counted the first close")
	}
}
