package engine

import (
	"cmp"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Subscription struct {
	User    string
	Plan    *rule.Plan
	Created time.Time
	starts  map[string]uint64
	born    time.Time
	mailbox *repository.Mailbox
}

type binding struct {
	sub   *Subscription
	start uint64
}

type group struct {
	plan    *rule.Plan
	members []binding
	refs    int
}

type boundary[Target any] struct {
	target Target
	price  float64
	at     bool
}

type levels[Target any] struct {
	entries  []boundary[Target]
	unsorted bool
}

type directions[Target any] struct {
	rising, falling levels[Target]
}

type dependency struct {
	spec indicator.Spec
	refs int
}

type book struct {
	tail        uint64
	groups      map[[32]byte]*group
	edges       directions[binding]
	guards      directions[*group]
	simple      []binding
	complex     []*group
	candles     []*group
	priceNodes  int
	candleNodes int
	added       uint64
	latest      time.Time
	needs       map[string]dependency
}

func newBook() *book {
	return &book{groups: make(map[[32]byte]*group)}
}

func (index *directions[Target]) side(rising bool) *levels[Target] {
	if rising {
		return &index.rising
	}
	return &index.falling
}

func compareBoundary[Target any](left, right boundary[Target]) int {
	if left.price != right.price || left.at == right.at {
		return cmp.Compare(left.price, right.price)
	}
	if left.at {
		return -1
	}
	return 1
}

func (entry boundary[Target]) reached(price float64) bool {
	return entry.price < price || (entry.at && entry.price == price)
}

func (index *directions[Target]) add(gate rule.PriceGate, target Target) {
	rising, inclusive := gate.Boundary()
	side := index.side(rising)
	entry := boundary[Target]{target, gate.Level, rising == inclusive}
	if end := len(side.entries); end > 0 && compareBoundary(side.entries[end-1], entry) > 0 {
		side.unsorted = true
	}
	side.entries = append(side.entries, entry)
}

func (side *levels[Target]) split(price float64) int {
	if side.unsorted {
		slices.SortStableFunc(side.entries, compareBoundary[Target])
		side.unsorted = false
	}
	return sort.Search(len(side.entries), func(pos int) bool { return !side.entries[pos].reached(price) })
}

func (side *levels[Target]) crossed(low, high float64) []boundary[Target] {
	first := side.split(low)
	entries := side.entries[first:]
	if len(entries) == 0 || !entries[0].reached(high) {
		return nil
	}
	if len(entries) == 1 || !entries[1].reached(high) {
		return entries[:1]
	}
	end := sort.Search(len(entries), func(pos int) bool { return !entries[pos].reached(high) })
	return entries[:end]
}

func insertByStart(rows []binding, entry binding) []binding {
	if len(rows) == 0 || rows[len(rows)-1].start <= entry.start {
		return append(rows, entry)
	}
	index := sort.Search(len(rows), func(index int) bool { return rows[index].start > entry.start })
	return slices.Insert(rows, index, entry)
}

func (index *book) add(symbol string, sub *Subscription) {
	index.addAt(sub, sub.starts[symbol])
}

func (index *book) addAt(sub *Subscription, start uint64) {
	plan := sub.Plan
	entry := binding{sub: sub, start: start}
	if sub.born.After(index.latest) {
		index.latest = sub.born
	}
	index.added = max(index.added, entry.start)
	set := index.groups[plan.Hash]
	gate, simple := plan.Gate()
	if set == nil {
		set = &group{}
		index.groups[plan.Hash] = set
	}
	set.refs++
	if simple {
		index.edges.add(gate, entry)
		index.simple = insertByStart(index.simple, entry)
		return
	}
	if set.plan == nil {
		set.plan = plan
		if !plan.UsesPrice {
			index.candles = append(index.candles, set)
			index.candleNodes += plan.Size()
		} else if guard, ok := plan.RequiredGate(); ok {
			index.guards.add(guard, set)
		} else {
			index.complex = append(index.complex, set)
			index.priceNodes += plan.Size()
		}
	}
	set.members = insertByStart(set.members, entry)
	for _, spec := range plan.Indicators {
		if index.needs == nil {
			index.needs = make(map[string]dependency)
		}
		index.needs[spec.Key] = dependency{spec: spec, refs: index.needs[spec.Key].refs + 1}
	}
}

func (index *book) remove(sub *Subscription) {
	plan := sub.Plan
	set := index.groups[plan.Hash]
	set.refs--
	if set.refs == 0 {
		delete(index.groups, plan.Hash)
	}
	matches := func(entry binding) bool { return entry.sub == sub }
	if gate, simple := plan.Gate(); simple {
		index.simple = slices.DeleteFunc(index.simple, matches)
		rising, _ := gate.Boundary()
		side := index.edges.side(rising)
		side.entries = slices.DeleteFunc(side.entries, func(entry boundary[binding]) bool { return entry.target.sub == sub })
		return
	}
	set.members = slices.DeleteFunc(set.members, matches)
	if len(set.members) == 0 {
		match := func(other *group) bool { return other == set }
		if !plan.UsesPrice {
			index.candles = slices.DeleteFunc(index.candles, match)
			index.candleNodes -= plan.Size()
		} else if guard, ok := plan.RequiredGate(); ok {
			rising, _ := guard.Boundary()
			side := index.guards.side(rising)
			side.entries = slices.DeleteFunc(side.entries, func(entry boundary[*group]) bool { return entry.target == set })
		} else {
			index.complex = slices.DeleteFunc(index.complex, match)
			index.priceNodes -= plan.Size()
		}
	} else {
		set.plan = set.members[0].sub.Plan
	}
	for _, spec := range plan.Indicators {
		dep := index.needs[spec.Key]
		dep.refs--
		if dep.refs == 0 {
			delete(index.needs, spec.Key)
		} else {
			index.needs[spec.Key] = dep
		}
	}
}

type onFire func(sub *Subscription, prev, current rule.Frame) error

func (index *book) changed(seq uint64, item observation) bool {
	return seq <= index.added || !item.prev.Valid || item.refined != nil || !maps.Equal(item.prev.Values, item.current.Values)
}

func (index *book) candidates(price float64) [2][]boundary[*group] {
	lower, upper := &index.guards.rising, &index.guards.falling
	return [2][]boundary[*group]{lower.entries[:lower.split(price)], upper.entries[upper.split(price):]}
}

func (index *book) cost(item observation, changed bool) int {
	units := len(index.needs)
	if changed {
		units += index.candleNodes
	}
	if changed || item.prev.Price != item.current.Price {
		units += index.priceNodes
		if len(index.guards.rising.entries)+len(index.guards.falling.entries) > 0 {
			units++
			for _, entries := range index.candidates(item.current.Price) {
				for _, entry := range entries {
					units += entry.target.plan.Size()
				}
			}
		}
	}
	return units
}

func (index *book) evaluate(seq uint64, item observation, fire onFire) error {
	return index.dispatch(seq, item, index.changed(seq, item), fire)
}

func (index *book) dispatch(seq uint64, item observation, changed bool, fire onFire) error {
	prev, current := item.reference(), item.current
	simple := eligible(index.simple, seq)
	for pos := len(simple) - 1; pos >= 0 && simple[pos].start == seq; pos-- {
		sub := simple[pos].sub
		if sub.Plan.Match(rule.Frame{}, current) {
			if err := fire(sub, rule.Frame{}, current); err != nil {
				return err
			}
		}
	}
	if prev.Valid && prev.Price != current.Price && len(simple) > 0 {
		side := index.edges.side(prev.Price < current.Price)
		low, high := min(prev.Price, current.Price), max(prev.Price, current.Price)
		for _, entry := range side.crossed(low, high) {
			if entry.target.start >= seq {
				continue
			}
			if err := fire(entry.target.sub, prev, current); err != nil {
				return err
			}
		}
	}
	if changed && len(index.candles) > 0 {
		if err := evaluateGroups(index.candles, seq, item, fire); err != nil {
			return err
		}
	}
	if changed || prev.Price != current.Price {
		if len(index.guards.rising.entries)+len(index.guards.falling.entries) > 0 {
			matches := newMatches(item)
			for _, entries := range index.candidates(current.Price) {
				for _, entry := range entries {
					if err := entry.target.evaluate(seq, &matches, fire); err != nil {
						return err
					}
				}
			}
		}
		if len(index.complex) > 0 {
			return evaluateGroups(index.complex, seq, item, fire)
		}
	}
	return nil
}

func evaluateGroups(groups []*group, seq uint64, item observation, fire onFire) error {
	matches := newMatches(item)
	for _, set := range groups {
		if err := set.evaluate(seq, &matches, fire); err != nil {
			return err
		}
	}
	return nil
}

type groupMatches struct {
	now, first, prior, priorFirst rule.FrameMatch
}

func newMatches(item observation) groupMatches {
	return groupMatches{
		now:        rule.FrameMatch{Previous: item.reference(), Current: item.current},
		first:      rule.FrameMatch{Current: item.current},
		prior:      rule.FrameMatch{Previous: item.before, Current: item.prev},
		priorFirst: rule.FrameMatch{Current: item.prev},
	}
}

func eligible(rows []binding, seq uint64) []binding {
	if len(rows) == 0 || rows[len(rows)-1].start <= seq {
		return rows
	}
	return rows[:sort.Search(len(rows), func(pos int) bool { return rows[pos].start > seq })]
}

func (set *group) evaluate(seq uint64, matches *groupMatches, fire onFire) error {
	members := eligible(set.members, seq)
	if len(members) == 0 || !matches.now.Match(set.plan) {
		return nil
	}
	prev, current := matches.now.Previous, matches.now.Current
	for len(members) > 0 && members[len(members)-1].start == seq {
		if !matches.first.Match(set.plan) {
			end := sort.Search(len(members), func(pos int) bool { return members[pos].start == seq })
			members = members[:end]
			break
		}
		if err := fire(members[len(members)-1].sub, rule.Frame{}, current); err != nil {
			return err
		}
		members = members[:len(members)-1]
	}
	if len(members) == 0 {
		return nil
	}
	if matches.prior.Match(set.plan) {
		if members[len(members)-1].start+1 != seq || matches.priorFirst.Match(set.plan) {
			return nil
		}
		first := sort.Search(len(members), func(pos int) bool { return members[pos].start+1 >= seq })
		members = members[first:]
	}
	for _, entry := range members {
		if err := fire(entry.sub, prev, current); err != nil {
			return err
		}
	}
	return nil
}
