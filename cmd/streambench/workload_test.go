package main

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"testing"
	"time"
)

func TestWorkloadEdges(t *testing.T) {
	rules := make([][]binding, profiles["quick"].symbols)
	for index := range rules {
		rules[index] = []binding{{index, "constant", true}, {index, "crossing", false}}
	}
	load := generate(rules, 2)
	observed := make(map[alertKey]int)
	for index := range rules {
		var previous, ticks int
		var previousMS int64
		for position, tick := range load.frames {
			var quote struct {
				Event, Symbol string
				Timestamp     int64
				Price         int
			}
			if err := json.Unmarshal(tick.wire, &quote); err != nil {
				t.Fatal(err)
			}
			if quote.Symbol != symbol(index) {
				continue
			}
			if quote.Event != "price" || quote.Timestamp < 1_000_000_000_000 || (ticks > 0 && quote.Timestamp-previousMS != int64(1-ticks%2)) {
				t.Fatal("unexpected event or timestamp", quote)
			}
			key := alertKey{index, "constant", quote.Symbol, quote.Timestamp * 1_000_000, quote.Price}
			if ticks == 0 {
				observed[key] = position
			} else if previous <= 105 && quote.Price > 105 {
				key.rule = "crossing"
				observed[key] = position
			}
			ticks++
			previous, previousMS = quote.Price, quote.Timestamp
		}
		if (index < 2 && ticks != 840) || (index >= 2 && ticks != 40) {
			t.Fatalf("symbol %d: unexpected traffic skew, ticks=%d", index, ticks)
		}
	}
	if len(observed) != 3*len(rules) || !maps.Equal(observed, load.want) {
		t.Fatal("planned alerts do not match independently reconstructed price edges")
	}
}

type inboxResponse []alert

func (rows inboxResponse) RoundTrip(*http.Request) (*http.Response, error) {
	body, err := json.Marshal(struct{ Alerts []alert }{rows})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
}

func TestVerifyRequiresExactPersistedEvents(t *testing.T) {
	now := time.Now()
	load := workload{
		frames: []frame{{sent: now, lower: now, upper: now.Add(time.Second)}},
		want:   map[alertKey]int{{0, "rule", "SIM000", 0, 90}: 0},
	}
	valid := alert{ID: "1", Rule: "rule", Symbol: "SIM000", Triggered: time.Unix(0, 0), Detected: now.Add(time.Millisecond)}
	valid.Values.Price = 90
	duplicate, unexpected, wrongPrice := valid, valid, valid
	duplicate.ID = "2"
	unexpected.Rule = "other"
	wrongPrice.Values.Price++
	for name, rows := range map[string]inboxResponse{
		"valid": {valid}, "missing": {}, "duplicate": {valid, duplicate}, "wrong rule": {unexpected},
		"extra": {valid, unexpected}, "wrong price at equal timestamp": {wrongPrice},
	} {
		t.Run(name, func(t *testing.T) {
			server := api{base: "http://127.0.0.1", client: &http.Client{Transport: rows}}
			err := load.verify(t.Context(), server, 1, 1)
			if (err == nil) != (name == "valid") {
				t.Fatalf("unexpected verification result: %v", err)
			}
		})
	}
}
