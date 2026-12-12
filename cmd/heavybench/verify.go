package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

type event struct {
	rule  string
	stamp time.Time
}

type alert struct {
	ID        string          `json:"alert_id"`
	Rule      string          `json:"rule_id"`
	Symbol    string          `json:"symbol"`
	Triggered time.Time       `json:"triggered_at"`
	Detected  time.Time       `json:"detected_at"`
	Values    json.RawMessage `json:"values"`
}

type expected struct {
	rule *subscription
	hit  firing
}

type receipts map[event][sha256.Size]byte

func (load workload) events(rules []subscription, hits []firing) []map[event]expected {
	inboxes := make([]map[event]expected, load.users)
	for owner := range inboxes {
		inboxes[owner] = make(map[event]expected)
	}
	for index := range rules {
		rule := &rules[index]
		inbox := inboxes[rule.owner]
		if index < load.rules {
			for _, hit := range hits {
				if hit.current["price"] > rule.level && hit.previous["price"] <= rule.level {
					inbox[event{rule.ID, hit.stamp}] = expected{rule, hit}
				}
			}
		} else {
			for wave := range load.requests {
				stamp := time.Unix(int64(1700000000+wave), 1000000).UTC()
				hit := firing{stamp, frame{"price": 100}, frame{"price": 101}}
				inbox[event{rule.ID, stamp}] = expected{rule, hit}
			}
		}
	}
	return inboxes
}

func checkRules(server api, users int, rules []subscription) error {
	remaining := make(map[string]subscription, len(rules))
	for _, rule := range rules {
		remaining[rule.ID] = rule
	}
	for owner := range users {
		var result struct{ Rules []subscription }
		if err := server.request(fmt.Sprintf("/users/%d/rules", owner), nil, 200, &result); err != nil {
			return err
		}
		for _, got := range result.Rules {
			want, exists := remaining[got.ID]
			if !exists || want.owner != owner || want.Name != got.Name || !slices.Equal(want.Symbols, got.Symbols) || !sameJSON(want.Condition, got.Condition) {
				return fmt.Errorf("user %d: unexpected or changed rule %s", owner, got.ID)
			}
			delete(remaining, got.ID)
		}
	}
	if len(remaining) != 0 {
		return fmt.Errorf("missing %d restored rules", len(remaining))
	}
	return nil
}

func verify(server api, inboxes []map[event]expected, prior receipts) (receipts, error) {
	seen := make(map[string]bool)
	rows := make(receipts)
	var stable, size, largest int
	for owner, want := range inboxes {
		var result struct{ Alerts []alert }
		if err := server.request(fmt.Sprintf("/users/%d/alerts", owner), nil, 200, &result); err != nil {
			return nil, err
		}
		if result.Alerts == nil || len(result.Alerts) != len(want) {
			return nil, fmt.Errorf("user %d: got %d alerts, want %d", owner, len(result.Alerts), len(want))
		}
		for _, row := range result.Alerts {
			key := event{row.Rule, row.Triggered.UTC()}
			entry, exists := want[key]
			if !exists || row.Symbol != entry.rule.Symbols[0] || seen[row.ID] || row.ID == "" || row.Detected.IsZero() {
				return nil, fmt.Errorf("user %d: unexpected event or invalid receipt %s for %v", owner, row.ID, key)
			}
			seen[row.ID] = true
			delete(want, key)
			if err := entry.hit.explain(*entry.rule).check(row.Values); err != nil {
				return nil, fmt.Errorf("user %d receipt %s: %w", owner, row.ID, err)
			}
			size += len(row.Values)
			largest = max(largest, len(row.Values))
			digest := sha256.Sum256(encode(row))
			if original, ok := prior[key]; ok {
				if original != digest {
					return nil, fmt.Errorf("user %d: receipt changed after restart for %v", owner, key)
				}
				stable++
			}
			rows[key] = digest
		}
	}
	if stable != len(prior) {
		return nil, fmt.Errorf("restored %d of %d receipts", stable, len(prior))
	}
	fmt.Printf("verified=%d stable_receipts=%d evidence_bytes=%d largest_evidence_bytes=%d\n", len(rows), stable, size, largest)
	return rows, nil
}
