package engine

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func BenchmarkCompoundSweep(bench *testing.B) {
	file, err := repository.Open(filepath.Join(bench.TempDir(), "compound.db"), 2)
	if err != nil {
		bench.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	core, err := New(file.DB)
	if err != nil {
		bench.Fatal(err)
	}
	const symbol = "EVAL:HOT"
	const subscribers = 10000
	var terms []string
	for _, interval := range []string{"1min", "5min", "1h"} {
		for _, study := range []string{"sma", "ema", "macd", "bbands", "roc", "rsi"} {
			terms = append(terms, fmt.Sprintf(`{"left":{"indicator":{"name":%q,"interval":%q}},"op":"gt","right":{"value":-1000}}`, study, interval))
		}
	}
	prefix := `{"all":[` + strings.Join(terms, ",") + `,{"left":{"price":{}},"op":"gte","right":{"value":`
	for index := range subscribers {
		condition := fmt.Sprintf("%s%g}}]}", prefix, 110+float64(index)/1024)
		plan, err := rule.Compile(rule.Rule{ID: rand.Text(), Name: fmt.Sprintf("watch-%d", index), Symbols: []string{symbol}, Condition: json.RawMessage(condition)})
		if err != nil {
			bench.Fatal(err)
		}
		next, err := core.admit(plan)
		if err != nil {
			bench.Fatal(err)
		}
		core.bind(&Subscription{User: fmt.Sprint(index % 200), Plan: plan}, next)
	}
	book, snapshot := core.books[symbol], &state{}
	for index := range 300 {
		tick := tickAt(symbol, time.Duration(index)*time.Hour, float64(95+index%7))
		snapshot.accept(tick, snapshot.advance(book, tick, true))
	}
	core.states[symbol] = snapshot
	bench.Run("reject", func(bench *testing.B) {
		item := snapshot.observe(rule.Frame{Valid: true, Price: 101, Values: snapshot.Last.Values})
		fail := func(*Subscription, rule.Frame, rule.Frame) error { bench.Fatal("unexpected hit"); return nil }
		for bench.Loop() {
			if err := book.dispatch(snapshot.Seq, item, true, fail); err != nil {
				bench.Fatal(err)
			}
		}
	})
	bench.Run("commit", func(bench *testing.B) {
		batch := []Tick{tickAt(symbol, 300*time.Hour, 99), tickAt(symbol, 300*time.Hour, 125)}
		for bench.Loop() {
			if err := core.Apply(Eval, batch); err != nil {
				bench.Fatal(err)
			}
		}
		var size int64
		if err := file.QueryRow("SELECT SUM(length(details)) FROM alerts").Scan(&size); err != nil || core.Stats().Alerts != uint64(bench.N*subscribers) {
			bench.Fatalf("missing evidence: %v, stats: %+v", err, core.Stats())
		}
		bench.ReportMetric(float64(size)/float64(bench.N*subscribers), "B/alert")
	})
}

func BenchmarkDenseSweep(bench *testing.B) {
	file, err := repository.Open(filepath.Join(bench.TempDir(), "dense.db"), 8)
	if err != nil {
		bench.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	core, err := New(file.DB)
	if err != nil {
		bench.Fatal(err)
	}
	const subscribers = 100000
	const symbol = "EVAL:HOT"
	for index := range subscribers {
		plan, err := rule.Compile(rule.Rule{ID: rand.Text(), Name: fmt.Sprintf("gate-%d", index), Symbols: []string{symbol}, Condition: json.RawMessage(fmt.Sprintf(`{"left":{"price":{}},"op":"gt","right":{"value":%d}}`, index+100))})
		if err != nil {
			bench.Fatal(err)
		}
		next, err := core.admit(plan)
		if err != nil {
			bench.Fatal(err)
		}
		core.bind(&Subscription{User: fmt.Sprint(index % 1000), Plan: plan}, next)
	}
	low, high := tickAt(symbol, 0, 100), tickAt(symbol, 0, subscribers+100)
	core.states[symbol] = &state{}
	if err := core.Apply(Eval, []Tick{low}); err != nil {
		bench.Fatal(err)
	}
	bench.Run("match", func(bench *testing.B) {
		var count int64
		fire := func(*Subscription, rule.Frame, rule.Frame) error { count++; return nil }
		item := observation{prev: rule.Frame{Valid: true, Price: low.Price}, current: rule.Frame{Valid: true, Price: high.Price}}
		index := core.books[symbol]
		for bench.Loop() {
			if err := index.evaluate(1, item, fire); err != nil {
				bench.Fatal(err)
			}
		}
		if count != int64(bench.N)*subscribers {
			bench.Fatal(count)
		}
	})
	bench.Run("commit", func(bench *testing.B) {
		batch := []Tick{low, high}
		before := core.Stats()
		for bench.Loop() {
			if err := core.Apply(Eval, batch); err != nil {
				bench.Fatal(err)
			}
		}
		after := core.Stats()
		if after.Alerts-before.Alerts != uint64(bench.N)*subscribers {
			bench.Fatal(after)
		}
		bench.ReportMetric(float64(after.CommitNS-before.CommitNS)/float64(bench.N), "flush+commit-ns/op")
	})
}

func compileBenchmark(bench *testing.B, expression string) *rule.Plan {
	bench.Helper()
	plan, err := rule.Compile(rule.Rule{Name: "test", Symbols: []string{"EVAL:HOT"}, Condition: json.RawMessage(expression)})
	if err != nil {
		bench.Fatal(err)
	}
	return plan
}

func BenchmarkDispatch(bench *testing.B) {
	for _, count := range []int{1000, 10000, 50000} {
		bench.Run(fmt.Sprintf("%d", count), func(bench *testing.B) {
			index := newBook()
			for level := range count {
				plan := compileBenchmark(bench, fmt.Sprintf(`{"left":{"price":{}},"op":"crosses_above","right":{"value":%d}}`, level))
				index.add("EVAL:HOT", &Subscription{Plan: plan})
			}
			prev := rule.Frame{Price: float64(count / 2), Valid: true}
			current := rule.Frame{Price: prev.Price + 0.1, Valid: true}
			bench.Run("indexed", func(bench *testing.B) {
				alerts := 0
				fire := func(*Subscription, rule.Frame, rule.Frame) error { alerts++; return nil }
				bench.ReportAllocs()
				for bench.Loop() {
					if err := index.evaluate(5, observation{before: prev, prev: prev, current: current}, fire); err != nil {
						bench.Fatal(err)
					}
				}
				if alerts != bench.N {
					bench.Fatal("unexpected fire count", alerts)
				}
			})
			bench.Run("scan", func(bench *testing.B) {
				alerts := 0
				bench.ReportAllocs()
				for bench.Loop() {
					for _, entry := range index.simple {
						if entry.sub.Plan.Match(prev, current) {
							alerts++
						}
					}
				}
				if alerts != bench.N {
					bench.Fatal("unexpected fire count", alerts)
				}
			})
		})
	}
}

func BenchmarkIndicatorFanout(bench *testing.B) {
	for _, unique := range []int{1, 10000} {
		bench.Run(fmt.Sprintf("%d_plans", unique), func(bench *testing.B) {
			index := newBook()
			for level := range unique {
				plan := compileBenchmark(bench, fmt.Sprintf(`{"left":{"indicator":{"name":"rsi","interval":"1min"}},"op":"gt","right":{"value":%f}}`, float64(level)/100))
				for range 10000 / unique {
					index.add("EVAL:HOT", &Subscription{Plan: plan})
				}
			}
			snapshot := &state{}
			for pos := range 300 {
				tick := tickAt("EVAL:HOT", time.Duration(pos)*time.Minute, float64(100+pos%5))
				snapshot.accept(tick, snapshot.advance(index, tick, true))
			}
			tick := tickAt("EVAL:HOT", 299*time.Minute+time.Second, 102)
			unexpected := func(*Subscription, rule.Frame, rule.Frame) error { bench.Fatal("intra-bar firing"); return nil }
			for _, dispatch := range []string{"change_only", "every_tick"} {
				bench.Run(dispatch, func(bench *testing.B) {
					bench.ReportAllocs()
					for bench.Loop() {
						tick.Price = 205 - tick.Price
						current := snapshot.advance(index, tick, true)
						var err error
						if dispatch == "change_only" {
							err = index.evaluate(snapshot.Seq, snapshot.observe(current), unexpected)
						} else {
							err = evaluateGroups(index.candles, snapshot.Seq, snapshot.observe(current), unexpected)
						}
						if err != nil {
							bench.Fatal(err)
						}
						snapshot.accept(tick, current)
					}
				})
			}
		})
	}
}

func BenchmarkDurable(bench *testing.B) {
	for _, size := range []int{1, 128, 512} {
		bench.Run(fmt.Sprintf("batch_%d", size), func(bench *testing.B) {
			file, err := repository.Open(filepath.Join(bench.TempDir(), "bench.db"), 2)
			if err != nil {
				bench.Fatal(err)
			}
			defer func() { _ = file.Close() }()
			core, err := New(file.DB)
			if err != nil {
				bench.Fatal(err)
			}
			if _, err := core.Create("bench", compileBenchmark(bench, aboveTen).Rule); err != nil {
				bench.Fatal(err)
			}
			batch := make([]Tick, size)
			for pos := range batch {
				batch[pos] = tickAt("EVAL:HOT", 0, float64(1+pos%5))
			}
			bench.ReportAllocs()
			for bench.Loop() {
				if err := core.Apply(Eval, batch); err != nil {
					bench.Fatal(err)
				}
			}
			bench.ReportMetric(float64(core.Stats().Ticks)/bench.Elapsed().Seconds(), "ticks/s")
		})
	}
}

func BenchmarkDurableFanout(bench *testing.B) {
	for _, distinct := range []int{1, 10000} {
		bench.Run(fmt.Sprintf("%d_plans", distinct), func(bench *testing.B) {
			file, err := repository.Open(filepath.Join(bench.TempDir(), "fanout.db"), 2)
			if err != nil {
				bench.Fatal(err)
			}
			defer func() { _ = file.Close() }()
			core, err := New(file.DB)
			if err != nil {
				bench.Fatal(err)
			}
			const subscribers = 10000
			for index := range subscribers {
				threshold := 1 + index%distinct
				plan, err := rule.Compile(rule.Rule{ID: fmt.Sprintf("rule-%d", index), Name: fmt.Sprintf("Gate %d", index), Symbols: []string{"EVAL:HOT"},
					Condition: json.RawMessage(fmt.Sprintf(`{"left":{"price":{}},"op":"crosses_above","right":{"value":%d}}`, threshold))})
				if err != nil {
					bench.Fatal(err)
				}
				next, err := core.admit(plan)
				if err != nil {
					bench.Fatal(err)
				}
				core.bind(&Subscription{User: fmt.Sprintf("user-%d", index%200), Plan: plan}, next)
			}
			core.states["EVAL:HOT"] = &state{}
			batch := []Tick{tickAt("EVAL:HOT", 0, 1), tickAt("EVAL:HOT", 0, subscribers+1)}
			bench.ReportAllocs()
			for bench.Loop() {
				if err := core.Apply(Eval, batch); err != nil {
					bench.Fatal(err)
				}
			}
			if core.Stats().Alerts != uint64(bench.N*subscribers) {
				bench.Fatal("unexpected alert count")
			}
			bench.ReportMetric(float64(core.Stats().Alerts)/bench.Elapsed().Seconds(), "alerts/s")
		})
	}
}
