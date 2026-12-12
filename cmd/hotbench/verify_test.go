package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"
)

func TestPlannedEdges(t *testing.T) {
	for _, load := range []workload{
		{users: 2, rules: 3, spikes: 2, batch: 6, fanouts: 1},
		{users: 7, rules: 51, spikes: 4, batch: 17, fanouts: 10},
		{users: 11, rules: 11, spikes: 1, batch: 7, fanouts: 32},
	} {
		ids := make([]string, load.rules)
		for index := range ids {
			ids[index] = fmt.Sprint(index)
		}
		actual := make([]map[event]int, load.users)
		for user := range actual {
			actual[user] = make(map[event]int)
		}
		previous := floor
		for ordinal := 1; ordinal < load.spikes+2*load.fanouts; ordinal++ {
			prices := load.prices()
			if ordinal > load.spikes {
				prices = []int{floor + (ordinal-load.spikes)%2*load.rules}
			}
			for _, price := range prices {
				hits := 0
				for index, id := range ids {
					if previous <= floor+index && price > floor+index {
						owner := actual[index%load.users]
						key := event{id, stamp(ordinal), price}
						if _, ok := owner[key]; ok {
							t.Fatal("ambiguous expected event", key)
						}
						owner[key] = len(owner)
						hits++
					}
				}
				if (ordinal <= load.spikes && hits > 8) || (ordinal > load.spikes && hits != price-floor) {
					t.Fatalf("batch %d at price %d: unexpected fanout %d", ordinal, price, hits)
				}
				previous = price
			}
		}
		for user, rows := range actual {
			if !maps.Equal(rows, load.expected(ids, user)) {
				t.Fatalf("user %d: planned events differ from independent threshold scan", user)
			}
		}
	}
}

type inbox [][]alert

func (rows inbox) RoundTrip(request *http.Request) (*http.Response, error) {
	var user int
	if _, err := fmt.Sscanf(request.URL.Path, "/users/%d/alerts", &user); err != nil {
		return nil, err
	}
	body, err := json.Marshal(struct{ Alerts []alert }{rows[user]})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
}

func TestVerifyPersistedReceipts(t *testing.T) {
	load := workload{users: 2, rules: 3, spikes: 1, batch: 6, fanouts: 2}
	ids := []string{"one", "two", "three"}
	row := func(id string, rule, ordinal, price int) alert {
		item := alert{receipt: receipt{id, stamp(8)}, Rule: ids[rule], Triggered: stamp(ordinal), Symbol: symbol}
		item.Values.Price = price
		return item
	}
	before := inbox{
		{row("a1", 0, 1, 101), row("a2", 0, 1, 102), row("a4", 0, 2, 103), row("a6", 2, 2, 103), row("a7", 0, 4, 103), row("a9", 2, 4, 103)},
		{row("a3", 1, 1, 102), row("a5", 1, 2, 103), row("a8", 1, 4, 103)},
	}
	prior := make([]receipts, load.users)
	server := api{t.Context(), "http://127.0.0.1", &http.Client{Transport: before}}
	if err := load.verify(server, ids, prior, false); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(inbox){
		"valid":         func(rows inbox) { slices.Reverse(rows[0]) },
		"missing":       func(rows inbox) { rows[1] = rows[1][:2] },
		"missing rearm": func(rows inbox) { rows[0] = rows[0][:6] },
		"duplicate":     func(rows inbox) { rows[0][5].Rule = ids[0] },
		"changed ID":    func(rows inbox) { rows[0][4].ID = "other" },
		"changed time":  func(rows inbox) { rows[1][2].Detected = stamp(8).Add(time.Nanosecond) },
		"empty ID":      func(rows inbox) { rows[0][6].ID = "" },
		"empty time":    func(rows inbox) { rows[0][6].Detected = time.Time{} },
		"reused":        func(rows inbox) { rows[0][6].ID = rows[1][1].ID },
		"wrong symbol":  func(rows inbox) { rows[0][3].Symbol = "EVAL:OTHER" },
		"wrong owner":   func(rows inbox) { rows[0][2], rows[1][1] = rows[1][1], rows[0][2] },
		"extra":         func(rows inbox) { rows[1] = append(rows[1], row("extra", 1, 5, 103)) },
	} {
		t.Run(name, func(t *testing.T) {
			rows := inbox{append(slices.Clone(before[0]), row("a10", 2, 5, 103)), slices.Clone(before[1])}
			mutate(rows)
			server.client.Transport = rows
			if err := load.verify(server, ids, prior, true); (err == nil) != (name == "valid") {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}
