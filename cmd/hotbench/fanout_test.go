package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (transport transportFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestFanoutAndRecoveryRequests(t *testing.T) {
	load := workload{users: 2, rules: 3, spikes: 2, batch: 6, fanouts: 3}
	steps := []struct {
		ordinal int
		prices  []int
		status  int
		body    string
	}{
		{3, []int{103}, 200, `{"accepted":1}`},
		{4, []int{100}, 200, `{"accepted":1}`},
		{5, []int{103}, 200, `{"accepted":1}`},
		{6, []int{100}, 200, `{"accepted":1}`},
		{7, []int{103}, 200, `{"accepted":1}`},
		{0, nil, 200, `{"mode":"offline","rules":3,"groups":3,"symbols":1,"ticks":18,"alerts":15,"commits":8}`},
		{6, []int{100}, 400, `{"error":"late"}`},
		{7, []int{103}, 200, `{"accepted":1}`},
		{8, []int{102, 103}, 200, `{"accepted":2}`},
		{0, nil, 200, `{"mode":"offline","rules":3,"groups":3,"symbols":1,"ticks":3,"alerts":1,"commits":2}`},
	}
	transport := transportFunc(func(request *http.Request) (*http.Response, error) {
		if len(steps) == 0 {
			t.Fatal("unexpected request", request.URL.Path)
		}
		step := steps[0]
		steps = steps[1:]
		if step.prices == nil {
			if request.Method != http.MethodGet || request.URL.Path != "/status" {
				t.Fatal("expected status request")
			}
		} else {
			if request.Method != http.MethodPost || request.URL.Path != "/eval/ticks" {
				t.Fatal("expected tick request")
			}
			var batch struct {
				Ticks []struct {
					Symbol    string
					Price     int
					Timestamp time.Time
				}
			}
			if err := json.NewDecoder(request.Body).Decode(&batch); err != nil || len(batch.Ticks) != len(step.prices) {
				t.Fatalf("ordinal %d: unexpected batch %+v: %v", step.ordinal, batch, err)
			}
			for index, tick := range batch.Ticks {
				if tick.Symbol != symbol || tick.Price != step.prices[index] || tick.Timestamp != stamp(step.ordinal) {
					t.Fatalf("ordinal %d: unexpected tick %+v", step.ordinal, tick)
				}
			}
		}
		return &http.Response{StatusCode: step.status, Body: io.NopCloser(strings.NewReader(step.body))}, nil
	})
	server := api{t.Context(), "http://127.0.0.1", &http.Client{Transport: transport}}
	if err := load.fanout(server); err != nil {
		t.Fatal(err)
	}
	if err := load.holdRearm(server); err != nil {
		t.Fatal(err)
	}
	if len(steps) != 0 {
		t.Fatal("missing requests", steps)
	}
}

func TestIncompleteAcknowledgement(t *testing.T) {
	transport := transportFunc(func(*http.Request) (*http.Response, error) {
		body := io.MultiReader(strings.NewReader(`{"accepted":1}`), iotest.ErrReader(io.ErrUnexpectedEOF))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(body)}, nil
	})
	server := api{t.Context(), "http://127.0.0.1", &http.Client{Transport: transport}}
	var stats phase
	if err := server.ticks(1, 200, &stats, 103); err == nil || len(stats.samples) != 0 {
		t.Fatalf("incomplete HTTP response: err=%v samples=%v", err, stats.samples)
	}
}

func TestFanoutReport(t *testing.T) {
	samples := []time.Duration{90 * time.Microsecond, 5 * time.Microsecond, 2 * time.Microsecond, 4 * time.Microsecond}
	for count, summary := range map[int]string{1: "[5]", 2: "[5 2] min=2 p50=2 max=5", 3: "[5 2 4] min=2 p50=4 max=5"} {
		want := "phase=fanout_first requests=1 ticks=1 alerts=3 request_us=90\n" +
			fmt.Sprintf("phase=fanout_repeat requests=%d ticks=%d alerts=%d request_us samples=%s\n", count, count, 3*count, summary)
		if got := fanoutReport(samples[:count+1], 3); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}
