package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestPeerSettings(test *testing.T) {
	defaults := settings{cycles: 2, rate: 20000, readers: 2, probe: time.Millisecond}
	peer := defaults
	if !peer.configure("peer", nil) || peer.profile != (profile{200, 600, 6, 200}) || peer.readers != 0 || peer.probe != 0 {
		test.Fatalf("unexpected peer defaults: %+v", peer)
	}
	stress := defaults
	if !stress.configure("stress", nil) || stress.profile != (profile{200, 500, 20, 2000}) || stress.readers != 2 || stress.probe != time.Millisecond {
		test.Fatalf("unexpected stress defaults: %+v", stress)
	}
	custom := defaults
	custom.rate, custom.burst = 1234, 17
	if !custom.configure("peer", map[string]bool{"probe": true, "readers": true}) || custom.rate != 1234 || custom.burst != 17 || custom.probe != time.Millisecond || custom.readers != 2 {
		test.Fatalf("unexpected overrides: %+v", custom)
	}
	for _, invalid := range []time.Duration{-time.Second, time.Microsecond} {
		custom.probe = invalid
		if custom.configure("peer", map[string]bool{"probe": true}) {
			test.Fatalf("accepted probe interval %s", invalid)
		}
	}
	custom.soak, custom.sample, custom.probe, custom.evalRate = time.Second, time.Second, time.Millisecond, 1
	if custom.configure("peer", map[string]bool{"probe": true}) {
		test.Fatal("accepted fixed-cycle probes during soak")
	}
}

func TestPeerWorkload(test *testing.T) {
	created := 0
	transport := transportFunc(func(request *http.Request) (*http.Response, error) {
		var body struct{ Symbols []string }
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body.Symbols) != 1 {
			test.Fatal(body, err)
		}
		created++
		response := fmt.Sprintf(`{"rule_id":"%s/%s/%d"}`, request.URL.Path, body.Symbols[0], created)
		return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader(response))}, nil
	})
	server := api{base: "http://127.0.0.1", client: &http.Client{Transport: transport}}
	rules, err := profiles["peer"].register(test.Context(), server)
	if err != nil || len(rules) != 600 || created != 3600 {
		test.Fatalf("registered %d rules on %d symbols: %v", created, len(rules), err)
	}
	owners := make([]int, 200)
	for index, group := range rules {
		seen := make(map[int]bool)
		constants := 0
		for _, rule := range group {
			prefix := fmt.Sprintf("/users/%d/rules/%s/", rule.user, symbol(index))
			if !strings.HasPrefix(rule.id, prefix) || seen[rule.user] {
				test.Fatalf("incorrect binding for symbol %d: %+v", index, rule)
			}
			seen[rule.user] = true
			owners[rule.user]++
			if rule.always {
				constants++
			}
		}
		if len(seen) != 6 || constants != 1 {
			test.Fatalf("unexpected rules for symbol %d: %+v", index, group)
		}
	}
	for user, count := range owners {
		if count != 18 {
			test.Fatalf("user %d has %d rules", user, count)
		}
	}
	load := generate(rules, 2)
	if len(load.frames) != 72000 || len(load.want) != 6600 {
		test.Fatalf("got %d frames and %d alerts", len(load.frames), len(load.want))
	}
}

func TestProbeBoundsWithLegacyStatus(test *testing.T) {
	for _, interval := range []time.Duration{0, time.Millisecond, time.Hour} {
		test.Run(interval.String(), func(test *testing.T) {
			synctest.Test(test, func(test *testing.T) {
				start := time.Now()
				finished := make(chan struct{})
				timer := time.AfterFunc(10*time.Millisecond, func() { close(finished) })
				defer timer.Stop()
				calls := 0
				transport := transportFunc(func(*http.Request) (*http.Response, error) {
					calls++
					body := fmt.Sprintf(`{"mode":"fixture","stream":{"connected":true,"subscribed":1,"ticks":2},"ticks":%d,"ingress_to_commit_us":{"count":%d}}`, calls, calls)
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				server := api{base: "http://127.0.0.1", client: &http.Client{Transport: transport}}
				config := settings{profile: profile{symbols: 1}, probe: interval}
				load := workload{frames: make([]frame, 2)}
				current, err := load.observe(test.Context(), server, config, finished)
				if err != nil || calls != 2 || current.AlertDurable != nil {
					test.Fatalf("unexpected legacy result: %+v after %d probes: %v", current, calls, err)
				}
				step := 10 * time.Millisecond
				if interval == time.Millisecond {
					step = interval
				}
				first, second := load.frames[0], load.frames[1]
				if !first.lower.IsZero() || first.upper.Sub(start) != step || second.lower != first.upper || second.upper.Sub(start) != 2*step {
					test.Fatalf("unexpected probe bounds: %+v", load.frames)
				}
			})
		})
	}
}

func TestAlertWindowCountsOnlyWebSocketAlerts(test *testing.T) {
	var current status
	if err := json.Unmarshal([]byte(`{"stream":{"ticks":20},"ticks":26,"alerts":10,"ingress_to_commit_us":{"count":20},"alert_ingress_to_commit_us":{"count":7,"p50":8,"p95":9,"p99":10,"max":11}}`), &current); err != nil {
		test.Fatal(err)
	}
	if current.AlertDurable == nil || current.AlertDurable.String() != "last=7 p50=8 p95=9 p99=10 max=11" {
		test.Fatalf("bad alert window: %+v", current.AlertDurable)
	}
	var drain drainCheck
	if ready, err := drain.ready(current, 20, 3); !ready || err != nil {
		test.Fatal(ready, err)
	}
	current.Alerts = 6603
	if ready, err := drain.ready(current, 20, 3); ready || err != nil {
		test.Fatal("expected one retry for a lagging window", ready, err)
	}
	current.AlertDurable.Count = 4096
	if ready, err := drain.ready(current, 20, 3); !ready || err != nil {
		test.Fatal(ready, err)
	}
	drain = drainCheck{}
	current.AlertDurable.Count = 20
	if ready, err := drain.ready(current, 20, 3); ready || err != nil {
		test.Fatal(ready, err)
	}
	if ready, err := drain.ready(current, 20, 3); ready || err == nil {
		test.Fatal("accepted tick-weighted samples for alert window")
	}
}
