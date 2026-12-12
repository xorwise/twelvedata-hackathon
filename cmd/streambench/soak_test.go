package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestSoakOptIn(t *testing.T) {
	base := settings{cycles: 2, rate: 20000, readers: 2, sample: time.Second, writers: 2, evalRate: 10}
	legacy := base
	if !legacy.configure("stress", nil) || legacy.writers != 0 || legacy.profile != profiles["stress"] {
		t.Fatalf("unexpected non-soak defaults: %+v", legacy)
	}
	if legacy.configure("quick", map[string]bool{"writers": true}) {
		t.Fatal("accepted soak flags outside soak mode")
	}
	base.soak = time.Minute
	if !base.configure("quick", nil) || base.burst != 200 || base.writers != 2 {
		t.Fatalf("unexpected soak defaults: %+v", base)
	}
	if base.configure("quick", map[string]bool{"cycles": true}) {
		t.Fatal("accepted conflicting volume controls")
	}
	for name, invalidate := range map[string]func(*settings){
		"unpaced":     func(config *settings) { config.rate = 0 },
		"unsafe rate": func(config *settings) { config.rate = 100001 },
		"overlong":    func(config *settings) { config.soak = time.Hour + 1 },
		"writers":     func(config *settings) { config.writers = 17 },
		"eval rate":   func(config *settings) { config.evalRate = 0 },
		"sampling":    func(config *settings) { config.sample = 0 },
		"tail":        func(config *settings) { config.tailBurst = -1 },
	} {
		config := base
		invalidate(&config)
		if config.configure("quick", nil) {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSoakOracleAcrossPartialCycles(t *testing.T) {
	for _, size := range profiles {
		rules := make([][]binding, size.symbols)
		for index := range rules {
			name := symbol(index)
			rules[index] = []binding{{index, "once-" + name, true}, {index, "edge-" + name, false}}
		}
		span := 3 * size.symbols * rounds
		for _, frames := range []int{1, size.symbols, span, 2*span + 3*size.symbols + 1, 3*span - 1} {
			load := soak{want: streamEvents(rules, frames)}
			previous := make([]int, size.symbols)
			for position := range frames {
				tick := quoteAt(position, size.symbols)
				before := previous[tick.index]
				previous[tick.index] = tick.price
				if before != 0 && (before > 105 || tick.price <= 105) {
					continue
				}
				name := symbol(tick.index)
				rule := "edge-" + name
				if before == 0 {
					rule = "once-" + name
				}
				row := alert{ID: "valid", Rule: rule, Symbol: name, Triggered: time.UnixMilli(tick.millis()), Detected: time.Now()}
				row.Values.Price = tick.price
				if err := load.accept(tick.index, row); err != nil {
					t.Fatal(err)
				}
				if err := load.accept(tick.index, row); err == nil {
					t.Fatal("duplicate accepted")
				}
			}
			for _, events := range load.want {
				if events.left != 0 {
					t.Fatalf("%d frames: unconsumed events %+v", frames, events)
				}
			}
		}
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (transport transportFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestEvalRequiresTwoAcceptedTicks(t *testing.T) {
	requests := 0
	transport := transportFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodPost || request.URL.Path != "/eval/ticks" {
			t.Fatal(request.Method, request.URL.Path)
		}
		var batch struct {
			Ticks []struct {
				Symbol    string
				Timestamp time.Time
				Price     int
			}
		}
		if err := json.NewDecoder(request.Body).Decode(&batch); err != nil || len(batch.Ticks) != 2 {
			t.Fatal(batch, err)
		}
		for index, tick := range batch.Ticks {
			if tick.Symbol != "EVAL:BENCH03" || tick.Price != 90+20*index || tick.Timestamp.UnixMilli() != epochMS+int64(requests*2+index) {
				t.Fatalf("bad tick %+v", tick)
			}
		}
		requests++
		body := fmt.Sprintf(`{"accepted":%d}`, 3-requests)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	meter := meter{api: api{base: "http://127.0.0.1", client: &http.Client{Transport: transport}}}
	err := meter.writeEval(t.Context(), time.Now().Add(-time.Second), 3, 3, 100)
	if err == nil || !strings.Contains(err.Error(), "accepted 1 of 2") || meter.acked.Load() != 1 || requests != 2 {
		t.Fatalf("unexpected result %v, %d requests, %d acknowledgements", err, requests, meter.acked.Load())
	}
}

func TestScanInboxRejectsBadResponses(t *testing.T) {
	for _, body := range []string{
		`{}`, `{"alerts":null}`, `{"alerts":[{}]}`, `{"alerts":[{"alert_id":"1"},{"alert_id":"1"}]}`,
		`{"alerts":[{"alert_id":"1"}]`, `{"alerts":[]} {}`, `{"unexpected":[]}`,
	} {
		if err := scanInbox(strings.NewReader(body), func(alert) error { return nil }); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestRSSUnitsAndUnavailableSamples(t *testing.T) {
	if got := rssValue(procRSS("VmHWM:\t1500 kB\nVmRSS:\t1234 kB\n")); got != "1234" {
		t.Fatalf("RSS = %s", got)
	}
	for _, text := range []string{"", "VmRSS: 1234 bytes", "VmRSS: ? kB", "VmRSS: 0 kB", "VmRSS: -1 kB"} {
		if got := rssValue(procRSS(text)); got != "n/a" {
			t.Errorf("RSS for %q = %s", text, got)
		}
	}
}
