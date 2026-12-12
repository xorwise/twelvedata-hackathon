package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestScenarios(test *testing.T) {
	loads, err := scenarios("1,8,16", 1000, 200, 1, 1, 0)
	want := []workload{{1, 1000, 1, 1, 0}, {8, 200, 1, 1, 0}, {16, 200, 1, 1, 0}}
	if err != nil || !slices.Equal(loads, want) {
		test.Fatalf("defaults: %v, %v", loads, err)
	}
	loads, err = scenarios("3", 10, 1, 0, 100, 80)
	if err != nil || loads[0].calls != 4 {
		test.Fatalf("rounding: %v, %v", loads, err)
	}
	for _, list := range []string{"", "0", "8,8", "2,", "5.5", "65", "64"} {
		if _, err := scenarios(list, 1000, 200, 1, 1, 0); err == nil {
			test.Errorf("accepted %q for 200 calls per client", list)
		}
	}
	for _, args := range [][3]int{{501, 1, 0}, {-1, 1, 0}, {1, 0, 0}, {1, 101, 80}, {1, 1, -1}, {1, 1, 100}} {
		if _, err := scenarios("1", 1, 1, args[0], args[1], args[2]); err == nil {
			test.Errorf("accepted invalid alerts/symbols/hot: %v", args)
		}
	}
}

func TestNearestRank(test *testing.T) {
	result := measurement{samples: make([]time.Duration, 101)}
	for index := range result.samples {
		result.samples[index] = time.Duration(index+1) * time.Microsecond
	}
	for rank, want := range map[int]int64{50: 51, 95: 96, 99: 100, 100: 101} {
		if got := result.percentile(rank); got != want {
			test.Fatalf("p%d: got %d, want %d", rank, got, want)
		}
	}
	result.samples = result.samples[:100]
	if result.percentile(99) != 99 || result.percentile(50) != 50 {
		test.Fatal("exact rank rounded up")
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (send roundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return send(request)
}

func TestDispatch(test *testing.T) {
	load := workload{3, 3, 1, 1, 0}
	for _, reply := range []string{`{"accepted":1000}`, `{"accepted":999}`, `{"accepted":1000}{}`, `{"accepted":`, `unavailable`} {
		ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
		clients := make([]api, load.clients)
		bodies := make([][][]byte, load.clients)
		calls := make([]int, load.clients)
		var arrived atomic.Int32
		ready := make(chan struct{})
		for client := range clients {
			for number := range load.calls {
				bodies[client] = append(bodies[client], load.batch(load.names(client), number))
			}
			send := roundTrip(func(request *http.Request) (*http.Response, error) {
				defer func() { _ = request.Body.Close() }()
				if request.Method != "POST" || request.URL.Path != "/eval/ticks" || request.Header.Get("Content-Type") != "application/json" {
					return nil, fmt.Errorf("unexpected request: %v", request)
				}
				calls[client]++
				if calls[client] == 1 && int(arrived.Add(1)) == load.clients {
					close(ready)
				}
				select {
				case <-ready:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				status, body := 200, `{"accepted":1000}`
				if client == 1 && calls[client] == 2 {
					body = reply
					if body == "unavailable" {
						status = 503
					}
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			clients[client] = api{ctx, "http://127.0.0.1", &http.Client{Transport: send}}
		}
		result, err := load.dispatch(clients, bodies)
		cancel()
		valid := reply == `{"accepted":1000}`
		if (err == nil) != valid || len(result.samples) != 9 || result.elapsed <= 0 || calls[0] != 3 || calls[2] != 3 || (calls[1] == 3) != valid {
			test.Fatalf("reply %s: calls=%v result=%+v err=%v", reply, calls, result, err)
		}
	}
}

func inboxAPI(test *testing.T, rows [][]alert) api {
	send := roundTrip(func(request *http.Request) (*http.Response, error) {
		var client int
		if _, err := fmt.Sscanf(request.URL.Path, "/users/%d/alerts", &client); err != nil {
			return nil, err
		}
		body, err := json.Marshal(struct{ Alerts []alert }{rows[client]})
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})
	return api{test.Context(), "http://127.0.0.1", &http.Client{Transport: send}}
}

func TestGeneratedEvents(test *testing.T) {
	rules := []string{"one", "two"}
	for _, load := range []workload{{2, 2, 1, 1, 0}, {2, 2, 0, 8, 0}, {2, 2, 17, 7, 80}, {2, 2, 500, 500, 0}} {
		rows := make([][]alert, load.clients)
		owners := make(map[string]int)
		for client := range load.clients {
			rows[client] = []alert{}
			lastPrice := make(map[string]int)
			var last time.Time
			for number := range load.calls {
				var body struct {
					Ticks []struct {
						Symbol    string
						Timestamp time.Time
						Price     int
					}
				}
				if err := json.Unmarshal(load.batch(load.names(client), number), &body); err != nil || len(body.Ticks) != 1000 {
					test.Fatalf("ticks=%d err=%v", len(body.Ticks), err)
				}
				for position, tick := range body.Ticks {
					owner, exists := owners[tick.Symbol]
					if !strings.HasPrefix(tick.Symbol, "EVAL:") || exists && owner != client || !tick.Timestamp.After(last) || tick.Price <= 0 {
						test.Fatalf("invalid tick: %+v", tick)
					}
					if position < load.hot*10 && tick.Symbol != symbol(client, 0) {
						test.Fatal("hot symbol not reserved")
					}
					owners[tick.Symbol], last = client, tick.Timestamp
					if lastPrice[tick.Symbol] <= 100 && tick.Price > 100 {
						row := alert{Rule: rules[client], Symbol: tick.Symbol, Triggered: last}
						row.ID, row.Detected, row.Values.Price = fmt.Sprintf("%d:%d", client, len(rows[client])), last.Add(time.Hour), tick.Price
						rows[client] = append(rows[client], row)
					}
					lastPrice[tick.Symbol] = tick.Price
				}
				if len(rows[client]) != load.alerts*(number+1) || len(lastPrice) != load.symbols {
					test.Fatalf("load=%+v batch=%d alerts=%d symbols=%d", load, number, len(rows[client]), len(lastPrice))
				}
			}
		}
		prior, err := load.verify(inboxAPI(test, rows), rules, nil)
		if err != nil {
			test.Fatal(err)
		}
		slices.Reverse(rows[0])
		if _, err := load.verify(inboxAPI(test, rows), rules, prior); err != nil {
			test.Fatal(err)
		}
	}
}

func TestCorruptReceipts(test *testing.T) {
	load := workload{2, 2, 1, 1, 0}
	rules := []string{"one", "two"}
	rows := make([][]alert, 2)
	for client := range rows {
		for batch := range load.calls {
			row := alert{Rule: rules[client], Symbol: symbol(client, 0), Triggered: stamp(batch, 999)}
			row.ID, row.Detected, row.Values.Price = fmt.Sprintf("%d:%d", client, batch), stamp(batch, 999), 101
			rows[client] = append(rows[client], row)
		}
	}
	prior, err := load.verify(inboxAPI(test, rows), rules, nil)
	if err != nil {
		test.Fatal(err)
	}
	for name, mutate := range map[string]func([][]alert){
		"missing":      func(got [][]alert) { got[0] = got[0][:1] },
		"extra":        func(got [][]alert) { got[0] = append(got[0], got[0][0]) },
		"same event":   func(got [][]alert) { got[0][1].Triggered = got[0][0].Triggered },
		"duplicate ID": func(got [][]alert) { got[0][1].ID = got[1][0].ID },
		"missing ID":   func(got [][]alert) { got[0][1].ID = "" },
		"changed ID":   func(got [][]alert) { got[0][1].ID = "other" },
		"detected":     func(got [][]alert) { got[0][1].Detected = stamp(5, 1) },
		"rule":         func(got [][]alert) { got[0][1].Rule = rules[1] },
		"symbol":       func(got [][]alert) { got[0][1].Symbol = symbol(1, 0) },
		"price":        func(got [][]alert) { got[0][1].Values.Price++ },
	} {
		got := [][]alert{slices.Clone(rows[0]), slices.Clone(rows[1])}
		mutate(got)
		if _, err := load.verify(inboxAPI(test, got), rules, prior); err == nil {
			test.Errorf("accepted %s", name)
		}
		if name != "changed ID" && name != "detected" {
			if _, err := load.verify(inboxAPI(test, got), rules, nil); err == nil {
				test.Errorf("accepted %s before kill", name)
			}
		}
	}
}
