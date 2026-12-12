package engine

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Tick struct {
	Symbol   string    `json:"symbol"`
	Time     time.Time `json:"timestamp"`
	Price    float64   `json:"price"`
	fallback *historyFallback
}

type historyFallback struct {
	verified map[string]bool
}

func (tick Tick) Validate() error {
	if !rule.ValidSymbol(tick.Symbol) {
		return errors.New("symbol: expected a non-empty instrument")
	}
	if year := tick.Time.Year(); year < 1970 || year > 2261 {
		return errors.New("timestamp: expected an RFC 3339 instant between 1970 and 2261")
	}
	if tick.Price <= 0 || math.IsNaN(tick.Price) || math.IsInf(tick.Price, 0) || tick.Price > 1e100 {
		return errors.New("price: expected a positive finite number up to 1e100")
	}
	return nil
}

type Bar struct {
	Start int64   `json:"start"`
	Close float64 `json:"close"`
}

type track struct {
	Kernel  *indicator.State `json:"kernel"`
	Open    Bar              `json:"open"`
	Seconds int64            `json:"seconds"`
	Warmed  bool             `json:"warmed"`
	Gap     int64            `json:"gap,omitempty"`
	Pending []Bar            `json:"pending,omitempty"`
	Seed    []Bar            `json:"seed,omitempty"`
}

type state struct {
	Seq     uint64             `json:"seq"`
	Stamp   time.Time          `json:"time"`
	Before  rule.Frame         `json:"before"`
	Last    rule.Frame         `json:"last"`
	Refined map[string]float64 `json:"refined,omitempty"`
	Tracks  map[string]*track  `json:"tracks,omitempty"`
}

func (snapshot *state) clone() *state {
	copyState := *snapshot
	copyState.Tracks = maps.Clone(snapshot.Tracks)
	for key, old := range snapshot.Tracks {
		item := *old
		item.Kernel = old.Kernel.Clone()
		item.Pending = slices.Clone(old.Pending)
		copyState.Tracks[key] = &item
	}
	return &copyState
}

func (snapshot *state) prune(keys []string) {
	if len(keys) == 0 {
		return
	}
	snapshot.Before.Values = maps.Clone(snapshot.Before.Values)
	snapshot.Last.Values = maps.Clone(snapshot.Last.Values)
	snapshot.Refined = maps.Clone(snapshot.Refined)
	for _, key := range keys {
		delete(snapshot.Tracks, key)
		delete(snapshot.Before.Values, key)
		delete(snapshot.Last.Values, key)
		delete(snapshot.Refined, key)
	}
}

func (snapshot *state) attach(spec indicator.Spec, synthetic bool) *track {
	if item := snapshot.Tracks[spec.Key]; item != nil {
		return item
	}
	if snapshot.Tracks == nil {
		snapshot.Tracks = make(map[string]*track)
	}
	seconds := int64(60)
	switch spec.Interval {
	case "5min":
		seconds = 300
	case "1h":
		seconds = 3600
	}
	item := &track{Kernel: indicator.New(spec), Seconds: seconds, Warmed: synthetic}
	snapshot.Tracks[spec.Key] = item
	return item
}

func mergeSeed(seed, bars []Bar, limit int) []Bar {
	if len(seed) == 0 {
		if len(bars) > limit {
			return slices.Clone(bars[len(bars)-limit:])
		}
		return bars
	}
	merged := make([]Bar, min(limit, len(seed)+len(bars)))
	start := len(merged)
	for start > 0 && (len(seed) > 0 || len(bars) > 0) {
		start--
		if len(seed) == 0 || (len(bars) > 0 && bars[len(bars)-1].Start > seed[len(seed)-1].Start) {
			merged[start] = bars[len(bars)-1]
			bars = bars[:len(bars)-1]
			continue
		}
		merged[start] = seed[len(seed)-1]
		seed = seed[:len(seed)-1]
		if len(bars) > 0 && bars[len(bars)-1].Start == merged[start].Start {
			bars = bars[:len(bars)-1]
		}
	}
	return merged[start:]
}

func (snapshot *state) warm(spec indicator.Spec, bars []Bar) bool {
	item := snapshot.attach(spec, false)
	if item.Gap != 0 {
		for len(bars) > 0 && bars[0].Start < item.Gap {
			bars = bars[1:]
		}
	}
	if item.Warmed && item.Open.Close != 0 {
		for len(bars) > 0 && bars[0].Start < item.Open.Start+item.Seconds {
			bars = bars[1:]
		}
		if len(bars) == 0 {
			return false
		}
	}
	seed := mergeSeed(item.Seed, bars, studySlots(spec))
	if item.Warmed && slices.Equal(item.Seed, seed) {
		return false
	}
	item.Seed = seed
	if item.Warmed {
		return true
	}
	item.Warmed = true
	if item.Open.Close == 0 {
		return true
	}
	if item.Gap == 0 {
		item.Kernel = indicator.New(spec)
	}
	item.Gap = 0
	for _, bar := range item.Pending {
		item.seedBefore(bar.Start)
		item.Kernel.Push(bar.Close)
	}
	item.Pending = nil
	item.seedBefore(item.Open.Start)
	value, ready := item.Kernel.Value()
	if !ready {
		return true
	}
	if snapshot.Refined == nil {
		snapshot.Refined = make(map[string]float64, len(snapshot.Last.Values)+1)
		maps.Copy(snapshot.Refined, snapshot.Last.Values)
	}
	snapshot.Refined[spec.Key] = value
	return true
}

func (item *track) seedBefore(start int64) {
	for index, bar := range item.Seed {
		if bar.Start >= start+item.Seconds {
			item.Seed = item.Seed[index:]
			return
		}
		if bar.Start+item.Seconds <= start {
			item.Kernel.Push(bar.Close)
		}
	}
	item.Seed = nil
}

func (item *track) missing(start int64) bool {
	latest := item.Open.Start
	if len(item.Seed) > 0 {
		latest = item.Seed[len(item.Seed)-1].Start
	}
	return start >= latest+2*item.Seconds
}

func (item *track) collectAfterGap(spec indicator.Spec, start int64) {
	item.Pending = append(item.Pending, item.Open)
	if len(item.Pending) > studySlots(spec) {
		item.Gap = item.Pending[1].Start
		item.Pending = item.Pending[1:]
		item.Kernel = indicator.New(spec)
		item.Seed = nil
	}
	first := len(item.Pending) - spec.Warmup
	if first < 0 || start-item.Pending[first].Start != int64(spec.Warmup)*item.Seconds {
		return
	}
	item.Kernel = indicator.New(spec)
	for _, bar := range item.Pending[first:] {
		item.Kernel.Push(bar.Close)
	}
	item.Pending = nil
	item.Seed = nil
	item.Gap = 0
	item.Warmed = true
}

func (item *track) rollover(spec indicator.Spec, start int64, fallback *historyFallback) {
	if item.Gap != 0 {
		item.collectAfterGap(spec, start)
		return
	}
	if item.Open.Close != 0 {
		item.Kernel.Push(item.Open.Close)
		if fallback != nil && item.Warmed && !fallback.verified[spec.Interval] && item.missing(start) {
			item.Gap = item.Open.Start + item.Seconds
			item.Warmed = false
			return
		}
		if !item.Warmed {
			item.Pending = append(item.Pending, item.Open)
			if len(item.Pending) >= spec.Warmup {
				item.Pending = nil
				item.Warmed = true
			}
		}
	}
	item.seedBefore(start)
}

func (snapshot *state) advance(index *book, tick Tick, synthetic bool) rule.Frame {
	if synthetic {
		tick.fallback = nil
	}
	values := snapshot.Last.Values
	changed := false
	for key, dep := range index.needs {
		item := snapshot.attach(dep.spec, synthetic)
		start := tick.Time.Unix() / item.Seconds * item.Seconds
		if item.Open.Close == 0 || start > item.Open.Start {
			item.rollover(dep.spec, start, tick.fallback)
			item.Open.Start = start
		}
		item.Open.Close = tick.Price
		value, ready := item.Kernel.Value()
		ready = ready && item.Gap == 0
		old, exists := values[key]
		if exists == ready && (!ready || value == old) {
			continue
		}
		if !changed {
			values = maps.Clone(values)
			if values == nil {
				values = make(map[string]float64, len(index.needs))
			}
			changed = true
		}
		if ready {
			values[key] = value
		} else {
			delete(values, key)
		}
	}
	return rule.Frame{Valid: true, Price: tick.Price, Values: values}
}

func (snapshot *state) accept(tick Tick, current rule.Frame) {
	if snapshot.Refined != nil {
		snapshot.Last.Values, snapshot.Refined = snapshot.Refined, nil
	}
	snapshot.Before, snapshot.Last = snapshot.Last, current
	snapshot.Seq++
	snapshot.Stamp = tick.Time.UTC()
}

func late(index int, tick Tick, prior time.Time) error {
	return fmt.Errorf("ticks[%d]: %s timestamp %s is before the previous tick %s", index, tick.Symbol, tick.Time.UTC().Format(time.RFC3339Nano), prior.UTC().Format(time.RFC3339Nano))
}

type Decision struct {
	Tick
	EvaluatedAt time.Time   `json:"evaluated_at,omitzero"`
	Match       bool        `json:"match"`
	Fired       bool        `json:"fired"`
	Actual      *Outcome    `json:"actual,omitempty"`
	Values      rule.Values `json:"values"`
}

type Outcome struct {
	Match bool `json:"match"`
	Fired bool `json:"fired"`
}

func Replay(plan *rule.Plan, ticks []Tick) ([]Decision, error) {
	if plan.Rule.Mode != "stream" {
		return nil, errors.New("rule: replay needs a stream rule without daily fields or news")
	}
	if len(ticks) == 0 || len(ticks) > 4096 || len(ticks)*plan.Size() > 65000 || len(ticks)*len(plan.Rule.Condition) > 12<<20 {
		return nil, errors.New("ticks: provide 1–4096 ticks and at most 65000 condition checks or 12 MiB of traces")
	}
	index := newBook()
	index.add("", &Subscription{Plan: plan})
	states := make(map[string]*state)
	slots := 0
	for _, study := range plan.Indicators {
		slots += studySlots(study)
	}
	frames := make([]Decision, 0, len(ticks))
	for pos, tick := range ticks {
		if err := tick.Validate(); err != nil {
			return nil, fmt.Errorf("ticks[%d]: %w", pos, err)
		}
		if !slices.Contains(plan.Rule.Symbols, tick.Symbol) {
			return nil, fmt.Errorf("ticks[%d]: symbol must appear in rule.symbols", pos)
		}
		snapshot := states[tick.Symbol]
		if snapshot == nil {
			if (len(states)+1)*slots > maxStudySlots {
				return nil, errors.New("replay: reduce distinct symbols or indicator windows")
			}
			snapshot = &state{}
			states[tick.Symbol] = snapshot
		}
		if tick.Time.Before(snapshot.Stamp) {
			return nil, late(pos, tick, snapshot.Stamp)
		}
		tick.Time = tick.Time.UTC()
		current := snapshot.advance(index, tick, true)
		frame := Decision{Tick: tick, Match: plan.Match(snapshot.Last, current), Values: plan.Explain(snapshot.Last, current)}
		err := index.evaluate(snapshot.Seq, snapshot.observe(current), func(*Subscription, rule.Frame, rule.Frame) error { frame.Fired = true; return nil })
		if err != nil {
			return nil, err
		}
		frames = append(frames, frame)
		snapshot.accept(tick, current)
	}
	return frames, nil
}
