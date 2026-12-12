package main

import (
	"fmt"
	"slices"
	"time"
)

func (server api) check(rules, symbols, requests, density int) error {
	var got struct {
		Mode                                           string
		Rules, Groups, Symbols, Ticks, Alerts, Commits int
	}
	if err := server.request("/status", nil, 200, &got); err != nil {
		return err
	}
	if got.Mode != "offline" || got.Rules != rules || got.Symbols != symbols || got.Groups != symbols ||
		got.Ticks != requests*batchSize || got.Alerts != requests*density || got.Commits < min(1, requests) || got.Commits > requests {
		return fmt.Errorf("status: got %+v, want offline rules=%d symbols=groups=%d ticks=%d alerts=%d", got, rules, symbols, requests*batchSize, requests*density)
	}
	if requests > 0 {
		fmt.Printf("clients=%d accepted=%d alerts=%d commits=%d\n", rules, got.Ticks, got.Alerts, got.Commits)
	}
	return nil
}

type receipt struct {
	ID       string    `json:"alert_id"`
	Detected time.Time `json:"detected_at"`
}

type alert struct {
	receipt
	Rule      string    `json:"rule_id"`
	Triggered time.Time `json:"triggered_at"`
	Symbol    string
	Values    struct{ Price int }
}

func (load workload) verify(server api, rules []string, prior []receipt) ([]receipt, error) {
	count := load.calls * load.alerts
	if len(rules) != load.clients || prior != nil && len(prior) != load.clients*count {
		return nil, fmt.Errorf("incomplete rule or receipt set: rules=%d receipts=%d", len(rules), len(prior))
	}
	seen := make(map[string]bool, load.clients*count)
	rows := prior
	if prior == nil {
		rows = make([]receipt, load.clients*count)
	}
	for client, rule := range rules {
		var inbox struct{ Alerts []alert }
		if err := server.request(fmt.Sprintf("/users/%d/alerts", client), nil, 200, &inbox); err != nil {
			return nil, err
		}
		if inbox.Alerts == nil || len(inbox.Alerts) != count {
			return nil, fmt.Errorf("client %d: expected %d alerts, got %d", client, count, len(inbox.Alerts))
		}
		slices.SortFunc(inbox.Alerts, func(left, right alert) int { return left.Triggered.Compare(right.Triggered) })
		for index, row := range inbox.Alerts {
			pair := ((index%load.alerts+1)*pairs - 1) / load.alerts
			when := stamp(index/load.alerts, pair*2+1)
			if row.Rule != rule || row.Symbol != symbol(client, load.instrument(pair)) || !row.Triggered.Equal(when) || row.Values.Price != 101 {
				return nil, fmt.Errorf("client %d alert %d: incorrect or duplicate event %+v", client, index, row)
			}
			if row.ID == "" || seen[row.ID] || row.Detected.IsZero() {
				return nil, fmt.Errorf("client %d alert %d: invalid or duplicate receipt %+v", client, index, row.receipt)
			}
			seen[row.ID] = true
			slot := client*count + index
			if prior == nil {
				rows[slot] = row.receipt
			} else if prior[slot] != row.receipt {
				return nil, fmt.Errorf("client %d alert %d: receipt changed after restart", client, index)
			}
		}
	}
	return rows, nil
}
