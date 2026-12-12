package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"testing"
	"time"
)

var testServer = flag.String("heavybench-server", "", "local Latch executable for the optional integration test")

func TestServer(test *testing.T) {
	if *testServer == "" {
		test.Skip("pass -args -heavybench-server /path/to/server for an isolated HTTP run")
	}
	for _, load := range []workload{{4, 13, 3, 6, 4, 3, 2}, {2, 5, 5, 3, 3, 0, 0}} {
		if err := load.run(test.Context(), *testServer); err != nil {
			test.Fatal(err)
		}
	}
}

func TestBoundsAndRanks(test *testing.T) {
	for _, load := range []workload{{200, 10000, 50, 128, 4, 4, 2}, {1, 1, 1, 1, 3, 0, 0}} {
		if !load.valid() {
			test.Fatalf("rejected %+v", load)
		}
	}
	for _, load := range []workload{
		{}, {1, 1, 2, 1, 4, 1, 0}, {2, 3, 2, 1, 4, 2, 0}, {1, 1, 1, 2, 2, 2, 1},
		{1, 10000, 50, 128, 4, 1, 2}, {200, 10000, 1, 128, 4, 11, 0}, {2, 3, 1, 4096, 128, 1, 0},
	} {
		if load.valid() {
			test.Fatalf("accepted %+v", load)
		}
	}
	values := make(samples, 101)
	for index := range values {
		values[index] = time.Duration(index+1) * time.Microsecond
	}
	for rank, want := range map[int]int64{50: 51, 95: 96, 99: 100, 100: 101} {
		if got := values.percentile(rank); got != want {
			test.Fatalf("p%d: got %d, want %d", rank, got, want)
		}
	}
}

func TestClosedCandles(test *testing.T) {
	var history []tick
	for index := range 101 {
		history = append(history, tick{hot, time.Unix(int64(index*3600), 0).UTC(), float64(index + 1)})
	}
	history[len(history)-1].Price = 999
	got := snapshot(history)
	for _, interval := range intervals {
		for name, value := range map[string]float64{
			"sma": 96, "ema": 96, "rsi": 100, "roc": 900.0 / 91, "macd": 7, "bbands": 90.5 + 2*math.Sqrt(33.25),
		} {
			if actual := got[label(name, interval)]; math.Abs(actual-value) > 1e-10 {
				test.Fatalf("%s %s: got %g, want %g", name, interval, actual, value)
			}
		}
	}
	if got["price"] != 999 || strength(make([]float64, 15)) != 0 {
		test.Fatal("open quote or flat RSI incorrect")
	}
}

func TestMarketAndConditions(test *testing.T) {
	load := workload{5, 17, 4, 7, 3, 4, 1}
	rules := load.subscriptions()
	unique := make(map[string]bool)
	for index := range load.rules {
		unique[string(rules[index].Condition)] = true
	}
	if len(unique) != load.plans {
		test.Fatalf("got %d distinct plans", len(unique))
	}
	var tree map[string]any
	if err := json.Unmarshal(rules[0].Condition, &tree); err != nil {
		test.Fatal(err)
	}
	var count, leaves int
	var walk func(map[string]any)
	walk = func(node map[string]any) {
		count++
		if node["op"] != nil {
			leaves++
			return
		}
		for _, children := range node {
			for _, child := range children.([]any) {
				walk(child.(map[string]any))
			}
		}
	}
	walk(tree)
	if count != nodes || leaves != comparisons {
		test.Fatalf("nodes=%d leaves=%d", count, leaves)
	}
	warm, timed, probe := load.market()
	hits := rises(slices.Concat(warm, timed, probe))
	if len(hits) != 5 || hits[0].stamp != timed[4].Stamp || hits[4].stamp != probe[2].Stamp {
		test.Fatal("incorrect fanout or restart timing")
	}
	first := hits[0].current
	if len(first) != 19 || first[label("ema", "1min")] == first[label("ema", "5min")] || first[label("ema", "5min")] == first[label("ema", "1h")] {
		test.Fatal("missing or identical study histories")
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (send roundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return send(request)
}

func TestExactReceipts(test *testing.T) {
	load := workload{2, 2, 1, 2, 4, 2, 0}
	rules := load.subscriptions()
	rules[0].ID, rules[1].ID = "first", "second"
	warm, timed, _ := load.market()
	hits := rises(slices.Concat(warm, timed))
	rows := make([][]alert, load.users)
	for owner, rule := range rules {
		for index, hit := range hits {
			rows[owner] = append(rows[owner], alert{fmt.Sprintf("%d:%d", owner, index), rule.ID, hot, hit.stamp, hit.stamp.Add(time.Hour), encode(hit.explain(rule))})
		}
	}
	send := roundTrip(func(request *http.Request) (*http.Response, error) {
		var owner int
		if _, err := fmt.Sscanf(request.URL.Path, "/users/%d/alerts", &owner); err != nil {
			return nil, err
		}
		body := encode(object{"alerts": rows[owner]})
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})
	server := api{test.Context(), "http://127.0.0.1", &http.Client{Transport: send}}
	check := func(prior receipts) (receipts, error) { return verify(server, load.events(rules, hits), prior) }
	prior, err := check(nil)
	if err != nil {
		test.Fatal(err)
	}
	slices.Reverse(rows[0])
	if _, err := check(prior); err != nil {
		test.Fatal(err)
	}
	original := slices.Clone(rows[0])
	for name, change := range map[string]func(*alert){
		"wrong owner":     func(row *alert) { row.Rule = rules[1].ID },
		"wrong symbol":    func(row *alert) { row.Symbol = "EVAL:OTHER" },
		"duplicate event": func(row *alert) { row.Triggered = rows[0][1].Triggered },
		"duplicate ID":    func(row *alert) { row.ID = rows[1][0].ID },
		"missing ID":      func(row *alert) { row.ID = "" },
		"zero detected":   func(row *alert) { row.Detected = time.Time{} },
		"changed ID":      func(row *alert) { row.ID = "new" },
		"changed time":    func(row *alert) { row.Detected = row.Detected.Add(time.Nanosecond) },
		"missing":         func(*alert) { rows[0] = rows[0][:1] },
		"extra":           func(*alert) { rows[0] = append(rows[0], rows[0][0]) },
	} {
		rows[0] = slices.Clone(original)
		change(&rows[0][0])
		if _, err := check(prior); err == nil {
			test.Errorf("accepted %s", name)
		}
	}
	for name, change := range map[string]func(*evidence){
		"name":      func(got *evidence) { got.Name = "other" },
		"price":     func(got *evidence) { got.Price++ },
		"previous":  func(got *evidence) { got.Previous["price"]++ },
		"indicator": func(got *evidence) { got.Current[label("macd", "1h")] += 0.0001 },
		"constant":  func(got *evidence) { delete(got.Previous, "110") },
		"extra key": func(got *evidence) { got.Current["extra"] = 0 },
		"trace":     func(got *evidence) { got.Tests[2].Match = !got.Tests[2].Match },
		"condition": func(got *evidence) { got.Condition = condition(111, true) },
	} {
		rows[0] = slices.Clone(original)
		got := hits[1].explain(rules[0])
		change(&got)
		rows[0][0].Values = encode(got)
		if _, err := check(nil); err == nil {
			test.Errorf("oracle accepted incorrect %s before restart", name)
		}
	}
}
