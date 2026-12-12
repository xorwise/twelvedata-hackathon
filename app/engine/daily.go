package engine

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Day struct {
	Date  string
	Frame rule.Frame
}

type Hit struct {
	Symbol string      `json:"symbol"`
	Date   string      `json:"triggered_at"`
	Values rule.Values `json:"values"`
}

func Backtest(plan *rule.Plan, symbol string, series []Day, days int) []Hit {
	start := max(0, len(series)-days)
	var prev rule.Frame
	if start > 0 {
		prev = series[start-1].Frame
	}
	var hits []Hit
	active := false
	for _, day := range series[start:] {
		match := plan.Match(prev, day.Frame)
		if match && !active {
			hits = append(hits, Hit{symbol, day.Date, plan.Explain(prev, day.Frame)})
		}
		prev, active = day.Frame, match
	}
	return hits
}

func SortHits(hits []Hit) {
	slices.SortFunc(hits, func(left, right Hit) int {
		if left.Date != right.Date {
			return cmp.Compare(left.Date, right.Date)
		}
		return cmp.Compare(left.Symbol, right.Symbol)
	})
}

func (engine *Engine) ObserveDays(symbol string, series []Day, subs ...*Subscription) error {
	if len(series) == 0 {
		return nil
	}
	for len(subs) > 0 {
		count := min(128, len(subs))
		if err := engine.dailyBatch(symbol, series, subs[:count]); err != nil {
			return err
		}
		subs = subs[count:]
	}
	return nil
}

func (engine *Engine) dailyBatch(symbol string, series []Day, subs []*Subscription) error {
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	write, err := repository.Begin(engine.db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	var fired uint64
	for _, sub := range subs {
		if engine.users[sub.User].lookup(sub.Plan.Rule.ID) != sub {
			continue
		}
		count, err := observeDays(write, sub, symbol, series)
		if err != nil {
			return err
		}
		fired += count
	}
	if err := engine.commit(write, commitWitness{}); err != nil {
		return err
	}
	engine.stats.alerts.Add(fired)
	return nil
}

type dailyFrame struct {
	rule.Frame
	Previous rule.Frame `json:"previous,omitzero"`
}

func missingIndicators(plan *rule.Plan, frame rule.Frame) bool {
	for _, study := range plan.Indicators {
		if _, ok := frame.Values[study.Key]; !ok {
			return true
		}
	}
	return false
}

func (saved dailyFrame) refresh(plan *rule.Plan, current rule.Frame, latest bool) (rule.Frame, bool) {
	changed := latest && !sameFields(plan.Fields, saved.Frame, current)
	var merged map[string]float64
	for _, study := range plan.Indicators {
		value, known := saved.Values[study.Key]
		_, supplied := current.Values[study.Key]
		switch {
		case supplied && !known:
			changed = true
		case known && !supplied:
			if merged == nil {
				merged = make(map[string]float64, len(current.Values)+1)
				maps.Copy(merged, current.Values)
			}
			merged[study.Key] = value
		}
	}
	if merged != nil {
		current.Values = merged
	}
	return current, changed
}

func sameFields(paths []string, left, right rule.Frame) bool {
	for _, path := range paths {
		before, had := left.Values[path]
		after, has := right.Values[path]
		if had != has || before != after {
			return false
		}
	}
	return true
}

func withCurrentFields(previous, current rule.Frame, paths []string) rule.Frame {
	if !previous.Valid || sameFields(paths, previous, current) {
		return previous
	}
	values := make(map[string]float64, len(previous.Values))
	maps.Copy(values, previous.Values)
	for _, path := range paths {
		if value, ok := current.Values[path]; ok {
			values[path] = value
		} else {
			delete(values, path)
		}
	}
	previous.Values = values
	return previous
}

func observeDays(write *repository.Write, sub *Subscription, symbol string, series []Day) (uint64, error) {
	id := sub.Plan.Rule.ID
	fields := sub.Plan.Fields
	latest := series[len(series)-1]
	var last string
	var active bool
	var data []byte
	var saved dailyFrame
	err := write.QueryRow(`SELECT date,active,frame FROM daily WHERE rule_id=? AND symbol=?`, id, symbol).Scan(&last, &active, &data)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err == nil {
		if latest.Date < last || (latest.Date == last && len(fields) == 0 && len(sub.Plan.Indicators) == 0) {
			return 0, nil
		}
		if err := json.Unmarshal(data, &saved); err != nil {
			return 0, err
		}
	} else {
		if len(series) > 1 {
			saved.Frame = series[len(series)-2].Frame
		}
		series = series[len(series)-1:]
	}
	provisional := last != "" && missingIndicators(sub.Plan, saved.Frame)
	if latest.Date == last && !provisional && sameFields(fields, saved.Frame, latest.Frame) {
		return 0, nil
	}
	var fired uint64
	changed := false
	for index, day := range series {
		if day.Date < last {
			continue
		}
		prev := saved.Frame
		if day.Date == last {
			if !provisional && day.Date != latest.Date {
				continue
			}
			var updated bool
			day.Frame, updated = saved.refresh(sub.Plan, day.Frame, day.Date == latest.Date)
			if !updated {
				continue
			}
			prev = saved.Previous
			if !prev.Valid && index > 0 {
				prev = series[index-1].Frame
			}
		} else if provisional {
			active = sub.Plan.Match(saved.Previous, saved.Frame)
		}
		prev = withCurrentFields(prev, day.Frame, fields)
		match := sub.Plan.Match(prev, day.Frame)
		if match && !active {
			stamp, err := time.Parse(time.DateOnly, day.Date)
			if err != nil {
				return 0, err
			}
			if err := write.Notify(sub.User, id, symbol, stamp, time.Now().UTC(), sub.Plan.Explain(prev, day.Frame)); err != nil {
				return 0, err
			}
			fired++
		}
		provisional = day.Date == latest.Date && missingIndicators(sub.Plan, day.Frame)
		hold := provisional && active && !match && (day.Date != last || !sub.Plan.Match(saved.Previous, saved.Frame))
		saved = dailyFrame{Frame: day.Frame}
		if len(fields) > 0 || provisional {
			saved.Previous = prev
		}
		last, active = day.Date, match || hold
		changed = true
	}
	if !changed {
		return 0, nil
	}
	data, err = json.Marshal(saved)
	if err != nil {
		return 0, err
	}
	_, err = write.Exec(`INSERT INTO daily(rule_id,symbol,date,active,frame) VALUES(?,?,?,?,?) ON CONFLICT(rule_id,symbol) DO UPDATE SET date=excluded.date,active=excluded.active,frame=excluded.frame`, id, symbol, last, active, data)
	return fired, err
}
