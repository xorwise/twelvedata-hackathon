package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"time"
)

type event struct {
	rule  string
	stamp time.Time
	price int
}

type receipt struct {
	ID       string    `json:"alert_id"`
	Detected time.Time `json:"detected_at"`
}

type receipts [][sha256.Size]byte

func (row receipt) digest() [sha256.Size]byte {
	return sha256.Sum256(row.Detected.UTC().AppendFormat([]byte(row.ID+"\x00"), time.RFC3339Nano))
}

func (load workload) expected(ids []string, user int) map[event]int {
	want := make(map[event]int, ((load.rules-1-user)/load.users+1)*load.fanouts)
	rise := func(ordinal, count int) {
		for index := user; index < count; index += load.users {
			want[event{ids[index], stamp(ordinal), floor + count}] = len(want)
		}
	}
	if user < load.width() {
		for batch := range load.spikes {
			rise(batch+1, 1)
			rise(batch+1, load.width())
		}
	}
	for index := range load.fanouts {
		rise(load.highOrdinal(index), load.rules)
	}
	return want
}

type alert struct {
	receipt
	Rule      string    `json:"rule_id"`
	Triggered time.Time `json:"triggered_at"`
	Symbol    string
	Values    struct{ Price int }
}

func (load workload) verify(server api, ids []string, prior []receipts, restored bool) error {
	name, total := "before_kill", load.alerts()
	if restored {
		name, total = "after_restart", total+1
	}
	alertIDs := make(map[string]bool, total)
	var matched, extra, duplicate, invalid, changed int
	stats := phase{start: time.Now()}
	for user := range load.users {
		want := load.expected(ids, user)
		if !restored {
			prior[user] = make(receipts, len(want))
		} else if len(prior[user]) != len(want) {
			return fmt.Errorf("user %d: missing pre-kill receipts", user)
		}
		if last := load.rules - 1; restored && last%load.users == user {
			want[event{ids[last], stamp(load.highOrdinal(load.fanouts-1) + 1), floor + load.rules}] = len(want)
		}
		seen := make([]bool, len(want))
		var inbox struct{ Alerts []alert }
		if err := server.request(fmt.Sprintf("/users/%d/alerts", user), "", 200, &inbox, &stats); err != nil {
			return err
		}
		for _, row := range inbox.Alerts {
			if row.ID == "" || alertIDs[row.ID] || row.Detected.IsZero() {
				invalid++
			}
			alertIDs[row.ID] = true
			index, ok := want[event{row.Rule, row.Triggered.UTC(), row.Values.Price}]
			switch {
			case !ok || row.Symbol != symbol:
				extra++
			case seen[index]:
				duplicate++
			default:
				if !restored {
					prior[user][index] = row.digest()
				} else if index < len(prior[user]) && prior[user][index] != row.digest() {
					changed++
				}
				seen[index] = true
				matched++
			}
		}
	}
	stats.report(name, 0, matched)
	missing := total - matched
	fmt.Printf("expected=%d matched=%d missing=%d extra=%d duplicate=%d invalid_receipts=%d changed_receipts=%d\n",
		total, matched, missing, extra, duplicate, invalid, changed)
	if missing+extra+duplicate+invalid+changed != 0 {
		return errors.New("inbox mismatch")
	}
	return nil
}

func (load workload) checkRules(server api, ids []string) error {
	seen := make([]bool, len(ids))
	stats := phase{start: time.Now()}
	for user := range load.users {
		var result struct {
			Rules []struct {
				ID        string `json:"rule_id"`
				Symbols   []string
				Condition struct {
					Left  struct{ Price *struct{} }
					Op    string
					Right struct{ Value int }
				}
			}
		}
		if err := server.request(fmt.Sprintf("/users/%d/rules", user), "", 200, &result, &stats); err != nil {
			return err
		}
		for _, rule := range result.Rules {
			index := rule.Condition.Right.Value - floor
			if index < 0 || index >= len(ids) || seen[index] || ids[index] != rule.ID || index%load.users != user ||
				len(rule.Symbols) != 1 || rule.Symbols[0] != symbol || rule.Condition.Left.Price == nil || rule.Condition.Op != "gt" {
				return fmt.Errorf("invalid or duplicate restored rule for user %d: %s", user, rule.ID)
			}
			seen[index] = true
		}
	}
	for index, found := range seen {
		if !found {
			return fmt.Errorf("missing restored rule %s", ids[index])
		}
	}
	stats.report("restored_rules", 0, 0)
	return nil
}
