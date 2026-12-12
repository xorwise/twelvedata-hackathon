package engine

import (
	"fmt"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Source uint8

const (
	WebSocket Source = iota
	Eval
)

type batchLimits struct {
	symbols, evidence, work int
	alerts                  uint64
}

func (engine *Engine) Apply(source Source, ticks []Tick) error {
	return engine.apply(source, ticks, batchLimits{symbols: 65536, evidence: 128 << 20, work: 1 << 27, alerts: 1 << 20}, nil, nil)
}

func (engine *Engine) ApplyLive(ticks []Tick, counts []int) error {
	return engine.ApplyReceived(ticks, nil, counts)
}

func (engine *Engine) ApplyReceived(ticks []Tick, arrivals []time.Time, counts []int) error {
	clear(counts)
	if arrivals != nil && len(ticks) != len(arrivals) {
		return fmt.Errorf("%w: provide one arrival instant per tick", ErrInvalid)
	}
	if len(counts) != len(ticks) {
		return fmt.Errorf("%w: provide one alert counter per tick", ErrInvalid)
	}
	if err := engine.apply(WebSocket, ticks, batchLimits{}, counts, arrivals); err != nil {
		clear(counts)
		return err
	}
	return nil
}

func (engine *Engine) apply(source Source, ticks []Tick, limits batchLimits, counts []int, arrivals []time.Time) error {
	if len(ticks) == 0 {
		return fmt.Errorf("%w: ticks must be a non-empty array", ErrInvalid)
	}
	for pos, tick := range ticks {
		if err := tick.Validate(); err != nil {
			return fmt.Errorf("%w: ticks[%d]: %w", ErrInvalid, pos, err)
		}
		if rule.IsEval(tick.Symbol) != (source == Eval) {
			return fmt.Errorf("%w: ticks[%d]: EVAL: symbols are required and exclusive to /eval/ticks", ErrInvalid, pos)
		}
	}
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	updates := make(map[string]*state)
	var delayed fences
	for pos, tick := range ticks {
		snapshot := updates[tick.Symbol]
		if snapshot == nil {
			if source == Eval && len(updates) >= limits.symbols {
				return fmt.Errorf("%w: ticks[%d]: use at most %d distinct symbols per batch", ErrInvalid, pos, limits.symbols)
			}
			if old := engine.states[tick.Symbol]; old != nil {
				snapshot = old.clone()
				if arrivals != nil && arrivals[pos].Before(engine.books[tick.Symbol].latest) {
					delayed.align(tick.Symbol, engine.books[tick.Symbol], old, ticks[pos:], arrivals[pos:])
				}
			} else {
				if source == WebSocket {
					continue
				}
				snapshot = &state{}
				if err := repository.Read(engine.db, tick.Symbol, snapshot); err != nil {
					return err
				}
			}
			updates[tick.Symbol] = snapshot
		}
		if source == Eval {
			if tick.Time.Before(snapshot.Stamp) {
				return fmt.Errorf("%w: %w", ErrInvalid, late(pos, tick, snapshot.Stamp))
			}
			snapshot.Stamp = tick.Time
		}
	}
	if len(updates) == 0 {
		return nil
	}
	write, err := repository.Begin(engine.db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	write.Reuse(&engine.blocks)
	var processed, fired, skipped uint64
	var witness commitWitness
	staged := engine.recorder.stage(len(ticks))
	defer func() { clear(staged) }()
	units, tracked := 0, 0
	var proof rule.Evidence
	for pos, tick := range ticks {
		snapshot := updates[tick.Symbol]
		if snapshot == nil {
			continue
		}
		if source == WebSocket && tick.Time.Before(snapshot.Stamp) {
			skipped++
			continue
		}
		if processed == 0 {
			witness = commitWitness{symbol: tick.Symbol, before: snapshot.Seq, after: snapshot}
		}
		processed++
		index := engine.books[tick.Symbol]
		if delayed.books != nil && delayed.books[tick.Symbol] != nil {
			index = delayed.books[tick.Symbol]
		}
		if index == nil {
			snapshot.accept(tick, rule.Frame{Valid: true, Price: tick.Price})
			continue
		}
		tracked++
		current := snapshot.advance(index, tick, source == Eval)
		detected := time.Now().UTC()
		item := snapshot.observe(current)
		changed := index.changed(snapshot.Seq, item)
		if source == Eval {
			limits.work -= index.cost(item, changed)
			if limits.work < 0 {
				return fmt.Errorf("%w: ticks[%d]: evaluation work limit reached; split the batch or simplify the active conditions", ErrInvalid, pos)
			}
		}
		before := fired
		var hadPrevious bool
		err := index.dispatch(snapshot.Seq, item, changed, func(sub *Subscription, prev, current rule.Frame) error {
			if fired == before || prev.Valid != hadPrevious {
				proof.Reset(prev, current)
				hadPrevious = prev.Valid
			}
			fired++
			if source == Eval && fired > limits.alerts {
				return fmt.Errorf("%w: ticks[%d]: maximum %d alerts per request; split the batch", ErrInvalid, pos, limits.alerts)
			}
			if err := write.Fired(sub.mailbox, tick.Symbol, tick.Time, detected, sub.Plan, &proof); err != nil {
				return err
			}
			if source == Eval && write.EvidenceBytes() > limits.evidence {
				return fmt.Errorf("%w: ticks[%d]: alert evidence exceeds %d bytes; split the batch or simplify rules", ErrInvalid, pos, limits.evidence)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if counts != nil {
			counts[pos] = int(fired - before)
		}
		if len(ticks)-pos <= maxStaged {
			item.stamp, item.evaluated = tick.Time.UTC(), detected
			if units+item.units() > maxUnits {
				clear(staged)
				staged, units = staged[:0], 0
			}
			staged = append(staged, pending{index, item})
			units += item.units()
		}
		snapshot.accept(tick, current)
	}
	for sub, starts := range delayed.starts {
		if err := write.SaveStarts(sub.Plan.Rule.ID, starts); err != nil {
			return err
		}
	}
	for symbol, snapshot := range updates {
		if err := write.Save(symbol, snapshot); err != nil {
			return err
		}
	}
	started := time.Now()
	if err := engine.commit(write, witness); err != nil {
		return err
	}
	elapsed := time.Since(started)
	engine.mu.Lock()
	defer engine.mu.Unlock()
	engine.stats.commitNS.Add(uint64(elapsed))
	for sub, starts := range delayed.starts {
		sub.starts = starts
	}
	for symbol, index := range delayed.books {
		engine.books[symbol] = index
	}
	if tracked > len(staged) {
		for symbol := range updates {
			if index := engine.books[symbol]; index != nil {
				index.tail = 0
			}
		}
	}
	engine.recorder.publish(staged)
	for symbol, snapshot := range updates {
		if engine.books[symbol] != nil {
			engine.states[symbol] = snapshot
		}
	}
	engine.stats.ticks.Add(processed)
	engine.stats.alerts.Add(fired)
	engine.stats.late.Add(skipped)
	engine.stats.commits.Add(1)
	return nil
}
