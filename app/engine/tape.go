package engine

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	maxSamples = 65536
	pageFrames = 512
	maxUnits   = 524288
	maxStaged  = 4096
)

type observation struct {
	stamp, evaluated      time.Time
	before, prev, current rule.Frame
	refined               map[string]float64
	previous              uint64
}

func (snapshot *state) observe(current rule.Frame) observation {
	return observation{before: snapshot.Before, prev: snapshot.Last, current: current, refined: snapshot.Refined}
}

func (item observation) reference() rule.Frame {
	prev := item.prev
	if item.refined != nil {
		prev.Values = item.refined
	}
	return prev
}

func (item observation) units() int {
	return 1 + len(item.before.Values) + len(item.prev.Values) + len(item.current.Values) + len(item.refined)
}

func (item observation) outcome(plan *rule.Plan) Outcome {
	match := plan.Match(item.reference(), item.current)
	return Outcome{Match: match, Fired: match && !plan.Match(item.before, item.prev)}
}

type pending struct {
	index *book
	item  observation
}

type tape struct {
	pages   [maxSamples / pageFrames]*[pageFrames]observation
	scratch []pending
	oldest  uint64
	next    uint64
	units   int
}

func (recording *tape) at(seq uint64) *observation {
	return &recording.pages[seq%maxSamples/pageFrames][seq%pageFrames]
}

func (recording *tape) stage(count int) []pending {
	recording.scratch = slices.Grow(recording.scratch, min(count, maxStaged))
	return recording.scratch
}

func (recording *tape) publish(batch []pending) {
	for _, entry := range batch {
		item := entry.item
		cost := item.units()
		if cost > maxUnits {
			entry.index.tail = 0
			continue
		}
		item.previous = entry.index.tail
		for recording.next-recording.oldest >= maxSamples || recording.units+cost > maxUnits {
			old := recording.at(recording.oldest)
			recording.units -= old.units()
			*old = observation{}
			recording.oldest++
		}
		page := recording.next % maxSamples / pageFrames
		if recording.pages[page] == nil {
			recording.pages[page] = new([pageFrames]observation)
		}
		*recording.at(recording.next) = item
		recording.units += cost
		recording.next++
		entry.index.tail = recording.next
	}
}

func (recording *tape) recent(tail uint64, count int) []observation {
	items := make([]observation, 0, count)
	for tail > recording.oldest && len(items) < count {
		item := recording.at(tail - 1)
		items = append(items, *item)
		tail = item.previous
	}
	slices.Reverse(items)
	return items
}

type Study struct {
	Key      string    `json:"key"`
	Ready    bool      `json:"ready"`
	OpenTime time.Time `json:"open_time,omitzero"`
	Close    float64   `json:"provisional_close,omitempty"`
}

type Trace struct {
	Symbol   string     `json:"symbol"`
	Observed uint64     `json:"observed"`
	Nodes    int        `json:"nodes"`
	Studies  []Study    `json:"studies"`
	Frames   []Decision `json:"frames"`
}

func (engine *Engine) Trace(user, id, symbol string, limit int) (Trace, error) {
	return engine.trace(user, id, symbol, limit, 0, nil)
}

type Experiment struct {
	Symbol    string          `json:"symbol"`
	Observed  uint64          `json:"observed"`
	Limit     int             `json:"limit"`
	Condition json.RawMessage `json:"condition"`
}

func (engine *Engine) Compare(user, id string, input Experiment) (Trace, error) {
	if input.Observed == 0 || input.Limit < 1 || input.Limit > 256 || uint64(input.Limit) > input.Observed {
		return Trace{}, fmt.Errorf("%w: use observed and the number of frames (1–256) from a non-empty trace", ErrInvalid)
	}
	plan, err := rule.Compile(rule.Rule{Name: "What if", Symbols: []string{input.Symbol}, Mode: "stream", Condition: input.Condition})
	if err != nil {
		return Trace{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if input.Limit*plan.Size() > 65000 || input.Limit*len(plan.Rule.Condition) > 12<<20 {
		return Trace{}, fmt.Errorf("%w: reduce the number of frames or simplify the comparison", ErrInvalid)
	}
	return engine.trace(user, id, input.Symbol, input.Limit, input.Observed, plan)
}

func (engine *Engine) trace(user, id, symbol string, limit int, through uint64, variant *rule.Plan) (Trace, error) {
	engine.mu.RLock()
	sub := engine.users[user].lookup(id)
	if sub == nil {
		engine.mu.RUnlock()
		return Trace{}, ErrNotFound
	}
	plan := sub.Plan
	if symbol == "" {
		symbol = plan.Rule.Symbols[0]
	}
	if plan.Rule.Mode != "stream" || !slices.Contains(plan.Rule.Symbols, symbol) || limit < 1 || limit > 256 {
		engine.mu.RUnlock()
		return Trace{}, fmt.Errorf("%w: trace needs a stream rule, a symbol from that rule and a limit of 1–256", ErrInvalid)
	}
	snapshot := engine.states[symbol]
	count := snapshot.Seq - sub.starts[symbol]
	tail := engine.books[symbol].tail
	if variant != nil {
		if through > count {
			engine.mu.RUnlock()
			return Trace{}, fmt.Errorf("%w: observed exceeds the number of recorded ticks", ErrInvalid)
		}
		for count > through && tail > engine.recorder.oldest {
			tail = engine.recorder.at(tail - 1).previous
			count--
		}
		plan = variant
	} else {
		limit = min(limit, int(count), 65000/plan.Size(), (12<<20)/len(plan.Rule.Condition))
	}
	items := engine.recorder.recent(tail, limit)
	engine.mu.RUnlock()
	if variant != nil {
		if len(items) != limit || count != through {
			return Trace{}, fmt.Errorf("%w: recording expired; follow the rule again to capture a fresh window", ErrInvalid)
		}
		known := make(map[string]bool, len(sub.Plan.Indicators))
		for _, study := range sub.Plan.Indicators {
			known[study.Key] = true
		}
		for _, study := range variant.Indicators {
			if !known[study.Key] {
				return Trace{}, fmt.Errorf("%w: %s was not recorded by this rule; reuse its original indicator settings or try the sandbox", ErrInvalid, study.Key)
			}
		}
	}

	trace := Trace{Symbol: symbol, Observed: count, Nodes: plan.Size(), Studies: make([]Study, 0, len(plan.Indicators)), Frames: make([]Decision, 0, len(items))}
	for _, spec := range plan.Indicators {
		study := Study{Key: spec.Key}
		if variant != nil {
			_, study.Ready = items[len(items)-1].current.Values[spec.Key]
		} else if item := snapshot.Tracks[spec.Key]; item != nil && item.Open.Close > 0 {
			study.Ready = item.Kernel.Ready
			study.OpenTime = time.Unix(item.Open.Start, 0).UTC()
			study.Close = item.Open.Close
		}
		trace.Studies = append(trace.Studies, study)
	}
	for pos, item := range items {
		offset := count - uint64(len(items)-pos)
		if offset < 2 {
			item.before = rule.Frame{}
		}
		if offset == 0 {
			item.prev = rule.Frame{}
		}
		outcome := item.outcome(plan)
		frame := Decision{
			Tick: Tick{Symbol: symbol, Time: item.stamp, Price: item.current.Price}, EvaluatedAt: item.evaluated,
			Match: outcome.Match, Fired: outcome.Fired, Values: plan.Explain(item.reference(), item.current),
		}
		if variant != nil {
			actual := item.outcome(sub.Plan)
			frame.Actual = &actual
		}
		trace.Frames = append(trace.Frames, frame)
	}
	return trace, nil
}
