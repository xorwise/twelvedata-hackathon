package engine

import (
	"maps"
	"sort"
	"time"
)

type fences struct {
	books  map[string]*book
	starts map[*Subscription]map[string]uint64
}

func (pending *fences) align(symbol string, current *book, snapshot *state, ticks []Tick, arrivals []time.Time) {
	stamp := snapshot.Stamp
	var early []time.Time
	for pos, tick := range ticks {
		if tick.Symbol != symbol || tick.Time.Before(stamp) {
			continue
		}
		if !arrivals[pos].Before(current.latest) {
			break
		}
		early = append(early, arrivals[pos])
		stamp = tick.Time
	}
	if len(early) == 0 {
		return
	}
	if pending.books == nil {
		pending.books = make(map[string]*book)
		pending.starts = make(map[*Subscription]map[string]uint64)
	}
	index := newBook()
	index.tail = current.tail
	add := func(entry binding) {
		sub := entry.sub
		start := entry.start
		if sub.born.After(early[0]) {
			skipped := sort.Search(len(early), func(pos int) bool { return !early[pos].Before(sub.born) })
			start = snapshot.Seq + uint64(skipped)
			if pending.starts[sub] == nil {
				pending.starts[sub] = make(map[string]uint64, len(sub.starts)+1)
				maps.Copy(pending.starts[sub], sub.starts)
			}
			pending.starts[sub][symbol] = start
		}
		index.addAt(sub, start)
	}
	for _, entry := range current.simple {
		add(entry)
	}
	for _, set := range current.groups {
		for _, entry := range set.members {
			add(entry)
		}
	}
	pending.books[symbol] = index
}
