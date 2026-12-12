package engine

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

var ErrNotFound = errors.New("rule not found for this user")
var ErrInvalid = errors.New("invalid request")

type account struct {
	rules   map[string]*Subscription
	mailbox *repository.Mailbox
	version string
}

func (owner *account) lookup(id string) *Subscription {
	if owner == nil {
		return nil
	}
	return owner.rules[id]
}

type Engine struct {
	compiler    rule.Compiler
	streamLimit int
	liveSymbols int
	writer      sync.Mutex
	failed      error
	fault       chan error
	mu          sync.RWMutex
	db          *sql.DB
	users       map[string]*account
	books       map[string]*book
	states      map[string]*state
	changed     chan struct{}
	count       int
	used        usage
	stats       counters
	readers     chan struct{}
	recorder    tape
	blocks      repository.BlockPool
}

func New(db *sql.DB) (*Engine, error) {
	if err := repository.Init(db); err != nil {
		return nil, err
	}
	engine := &Engine{db: db, users: make(map[string]*account), books: make(map[string]*book), states: make(map[string]*state), changed: make(chan struct{}, 1), readers: make(chan struct{}, 6), fault: make(chan error, 1)}
	err := repository.Load(db, func(record repository.Record) error {
		plan, err := engine.compiler.Compile(record.Rule)
		if err != nil {
			return fmt.Errorf("restore rule %s: %w", record.Rule.ID, err)
		}
		next, err := engine.admit(plan)
		if err != nil {
			return fmt.Errorf("restore rule %s: %w", record.Rule.ID, err)
		}
		engine.bind(&Subscription{User: record.User, Plan: plan, Created: record.Created, starts: record.Starts}, next)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for symbol := range engine.books {
		snapshot := &state{}
		if err := repository.Read(db, symbol, snapshot); err != nil {
			return nil, fmt.Errorf("restore %s: %w", symbol, err)
		}
		engine.states[symbol] = snapshot
	}
	return engine, nil
}

func (engine *Engine) bind(sub *Subscription, next usage) {
	engine.used = next
	owner := engine.users[sub.User]
	if owner == nil {
		owner = &account{rules: make(map[string]*Subscription), mailbox: repository.NewMailbox(sub.User)}
		engine.users[sub.User] = owner
	}
	owner.version = rand.Text()
	owner.rules[sub.Plan.Rule.ID] = sub
	sub.mailbox = owner.mailbox
	engine.count++
	if sub.Plan.Rule.Mode != "stream" {
		return
	}
	for _, symbol := range sub.Plan.Rule.Symbols {
		index := engine.books[symbol]
		if index == nil {
			index = newBook()
			engine.books[symbol] = index
			if !rule.IsEval(symbol) {
				engine.liveSymbols++
			}
		}
		index.add(symbol, sub)
	}
}

func (engine *Engine) signal(plan *rule.Plan) {
	for _, symbol := range plan.Rule.Symbols {
		if !rule.IsEval(symbol) {
			select {
			case engine.changed <- struct{}{}:
			default:
			}
			return
		}
	}
}

func (engine *Engine) Changed() <-chan struct{} { return engine.changed }

func (engine *Engine) LimitStream(maximum int) error {
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if engine.liveSymbols > maximum {
		return fmt.Errorf("restored %d live instruments, exceeding the WebSocket limit of %d", engine.liveSymbols, maximum)
	}
	engine.streamLimit = maximum
	return nil
}

func (engine *Engine) Create(user string, input rule.Rule) (string, error) {
	input.ID = rand.Text()
	plan, err := engine.compiler.Compile(input)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if err := engine.lockWriter(); err != nil {
		return "", err
	}
	defer engine.writer.Unlock()
	next, err := engine.admit(plan)
	if err != nil {
		return "", err
	}
	sub := &Subscription{User: user, Plan: plan, Created: time.Now().UTC()}
	newStates := make(map[string]*state)
	if plan.Rule.Mode == "stream" {
		count := engine.liveSymbols
		for _, symbol := range plan.Rule.Symbols {
			if !rule.IsEval(symbol) && engine.books[symbol] == nil {
				count++
			}
		}
		if engine.streamLimit > 0 && count > engine.streamLimit {
			return "", fmt.Errorf("%w: this rule needs %d distinct live symbols in total; WebSocket limit is %d. Remove unused subscriptions or use daily mode", ErrInvalid, count, engine.streamLimit)
		}
		for _, symbol := range plan.Rule.Symbols {
			snapshot := engine.states[symbol]
			if snapshot == nil {
				snapshot = &state{}
				if err := repository.Read(engine.db, symbol, snapshot); err != nil {
					return "", err
				}
				newStates[symbol] = snapshot
			}
			if snapshot.Seq > 0 {
				if sub.starts == nil {
					sub.starts = make(map[string]uint64)
				}
				sub.starts[symbol] = snapshot.Seq
			}
		}
	}
	if err := repository.Insert(engine.db, repository.Record{User: user, Rule: plan.Rule, Created: sub.Created, Starts: sub.starts}); err != nil {
		return "", err
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	for symbol, snapshot := range newStates {
		engine.states[symbol] = snapshot
	}
	sub.born = time.Now()
	engine.bind(sub, next)
	engine.signal(plan)
	return input.ID, nil
}

func (engine *Engine) RuleSnapshot(user, knownVersion string) ([]*Subscription, string) {
	engine.mu.RLock()
	owner := engine.users[user]
	if owner == nil {
		engine.mu.RUnlock()
		return nil, "empty"
	}
	version := owner.version
	if knownVersion == version {
		engine.mu.RUnlock()
		return nil, version
	}
	entries := make([]*Subscription, 0, len(owner.rules))
	for _, sub := range owner.rules {
		entries = append(entries, sub)
	}
	engine.mu.RUnlock()
	slices.SortFunc(entries, func(left, right *Subscription) int {
		if order := left.Created.Compare(right.Created); order != 0 {
			return order
		}
		return strings.Compare(left.Plan.Rule.ID, right.Plan.Rule.ID)
	})
	return entries, version
}

func (engine *Engine) List(user string) []rule.Rule {
	entries, _ := engine.RuleSnapshot(user, "")
	list := make([]rule.Rule, len(entries))
	for index, sub := range entries {
		list[index] = sub.Plan.Rule
	}
	return list
}

func (engine *Engine) Find(user, id string) (*Subscription, error) {
	engine.mu.RLock()
	defer engine.mu.RUnlock()
	sub := engine.users[user].lookup(id)
	if sub == nil {
		return nil, ErrNotFound
	}
	return sub, nil
}

func (engine *Engine) Delete(user, id string) error {
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	owner := engine.users[user]
	sub := owner.lookup(id)
	if sub == nil {
		return ErrNotFound
	}
	write, err := repository.Begin(engine.db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	if _, err := write.Exec(`DELETE FROM rules WHERE owner=? AND id=?`, user, id); err != nil {
		return err
	}
	updated := make(map[string]*state)
	if len(sub.Plan.Indicators) > 0 && sub.Plan.Rule.Mode == "stream" {
		for _, symbol := range sub.Plan.Rule.Symbols {
			var dead []string
			for _, spec := range sub.Plan.Indicators {
				if engine.books[symbol].needs[spec.Key].refs == 1 {
					dead = append(dead, spec.Key)
				}
			}
			if len(dead) == 0 {
				continue
			}
			snapshot := engine.states[symbol].clone()
			snapshot.prune(dead)
			if err := write.Save(symbol, snapshot); err != nil {
				return err
			}
			updated[symbol] = snapshot
		}
	}
	if err := engine.commit(write, commitWitness{}); err != nil {
		return err
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	for symbol, snapshot := range updated {
		engine.states[symbol] = snapshot
	}
	engine.release(sub.Plan)
	if sub.Plan.Rule.Mode == "stream" {
		for _, symbol := range sub.Plan.Rule.Symbols {
			index := engine.books[symbol]
			index.remove(sub)
			if len(index.groups) == 0 {
				delete(engine.books, symbol)
				delete(engine.states, symbol)
				if !rule.IsEval(symbol) {
					engine.liveSymbols--
				}
			}
		}
	}
	delete(owner.rules, id)
	owner.version = rand.Text()
	if len(owner.rules) == 0 {
		delete(engine.users, user)
	}
	engine.count--
	engine.signal(sub.Plan)
	return nil
}

func (engine *Engine) Inbox(ctx context.Context, user string, since time.Time, limit int, visit func(repository.Alert) error) error {
	select {
	case engine.readers <- struct{}{}:
		defer func() { <-engine.readers }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return repository.Inbox(ctx, engine.db, user, since, limit, visit)
}

type Demand struct {
	Symbols   []string
	Cold      map[string][]indicator.Spec
	Scheduled []*Subscription
}

func (engine *Engine) Demand() Demand {
	engine.mu.RLock()
	defer engine.mu.RUnlock()
	work := Demand{Cold: make(map[string][]indicator.Spec)}
	for symbol, index := range engine.books {
		if rule.IsEval(symbol) {
			continue
		}
		work.Symbols = append(work.Symbols, symbol)
		for key, dep := range index.needs {
			if item := engine.states[symbol].Tracks[key]; item == nil || !item.Warmed {
				work.Cold[symbol] = append(work.Cold[symbol], dep.spec)
			}
		}
	}
	for _, owner := range engine.users {
		for _, sub := range owner.rules {
			if sub.Plan.Rule.Mode != "stream" {
				work.Scheduled = append(work.Scheduled, sub)
			}
		}
	}
	return work
}

func (engine *Engine) MissingHistory(tick Tick) map[string][]indicator.Spec {
	if rule.IsEval(tick.Symbol) {
		return nil
	}
	engine.mu.RLock()
	defer engine.mu.RUnlock()
	index := engine.books[tick.Symbol]
	if index == nil || len(index.needs) == 0 {
		return nil
	}
	snapshot := engine.states[tick.Symbol]
	if tick.Time.Before(snapshot.Stamp) {
		return nil
	}
	var missing map[string][]indicator.Spec
	for key, dep := range index.needs {
		if track := snapshot.Tracks[key]; track != nil && track.Warmed && !track.missing(tick.Time.Unix()) {
			continue
		}
		if missing == nil {
			missing = make(map[string][]indicator.Spec)
		}
		missing[dep.spec.Interval] = append(missing[dep.spec.Interval], dep.spec)
	}
	return missing
}

func (engine *Engine) HistoryFallback(tick Tick, verified map[string]bool) Tick {
	engine.mu.RLock()
	defer engine.mu.RUnlock()
	if snapshot := engine.states[tick.Symbol]; snapshot != nil && snapshot.Seq != 0 && tick.Time.Unix()/60 > snapshot.Stamp.Unix()/60+1 {
		tick.fallback = &historyFallback{verified: verified}
	}
	return tick
}

func (engine *Engine) Warm(symbol string, specs []indicator.Spec, bars []Bar) error {
	if rule.IsEval(symbol) || len(bars) == 0 {
		return nil
	}
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	index := engine.books[symbol]
	if index == nil {
		return nil
	}
	snapshot := engine.states[symbol].clone()
	snapshot.Refined = maps.Clone(snapshot.Refined)
	bars = slices.Clone(bars)
	changed := false
	for _, spec := range specs {
		if index.needs[spec.Key].refs > 0 && snapshot.warm(spec, bars) {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	write, err := repository.Begin(engine.db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	if err := write.Save(symbol, snapshot); err != nil {
		return err
	}
	if err := engine.commit(write, commitWitness{}); err != nil {
		return err
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	engine.states[symbol] = snapshot
	return nil
}

type counters struct {
	ticks, alerts, commits, late, commitNS atomic.Uint64
}

type Stats struct {
	StreamLimit  int    `json:"stream_limit"`
	StreamDemand int    `json:"stream_demand"`
	Rules        int    `json:"rules"`
	Symbols      int    `json:"symbols"`
	Groups       int    `json:"groups"`
	Indicators   int    `json:"indicators"`
	Bindings     int    `json:"bindings"`
	StudySlots   int    `json:"study_slots"`
	Ticks        uint64 `json:"ticks"`
	Alerts       uint64 `json:"alerts"`
	Commits      uint64 `json:"commits"`
	Late         uint64 `json:"late_live_ticks"`
	CommitNS     uint64 `json:"commit_ns"`
}

func (engine *Engine) Stats() Stats {
	engine.mu.RLock()
	defer engine.mu.RUnlock()
	stats := Stats{Rules: engine.count, Symbols: len(engine.books), Ticks: engine.stats.ticks.Load(), Alerts: engine.stats.alerts.Load(), Commits: engine.stats.commits.Load(), Late: engine.stats.late.Load(), CommitNS: engine.stats.commitNS.Load()}
	stats.StreamLimit, stats.StreamDemand = engine.streamLimit, engine.liveSymbols
	stats.Groups, stats.Indicators = engine.used.groups, engine.used.studies
	stats.Bindings, stats.StudySlots = engine.used.bindings, engine.used.slots
	return stats
}
