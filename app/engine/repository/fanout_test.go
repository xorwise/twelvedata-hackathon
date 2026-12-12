package repository

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestMixedBlocksAndExistingInboxes(test *testing.T) {
	path := filepath.Join(test.TempDir(), "legacy.db")
	file, err := Open(path, 1)
	if err != nil {
		test.Fatal(err)
	}
	defer func() {
		if file != nil {
			_ = file.Close()
		}
	}()
	_, err = file.Exec(`CREATE TABLE alerts(id INTEGER PRIMARY KEY,owner TEXT,rule_id TEXT,symbol TEXT,triggered INTEGER,detected INTEGER,details BLOB);
		INSERT INTO alerts VALUES(1,'desk','old','EVAL:A',1,1,'{"price":42}')`)
	if err != nil {
		test.Fatal(err)
	}
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	stamp := time.Unix(100, 0).UTC()
	read := func(user string, since time.Time, limit int) []Alert {
		test.Helper()
		var result []Alert
		err := Inbox(test.Context(), file.DB, user, since, limit, func(alert Alert) error {
			result = append(result, alert)
			return nil
		})
		if err != nil {
			test.Fatal(err)
		}
		return result
	}
	write, err := Begin(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	defer write.Cancel()
	const total = 17010
	const leaf = `{"left":{"price":{}},"op":"gt","right":{"value":5}}`
	current := rule.Frame{Price: 6, Valid: true}
	owners := [2]*Mailbox{NewMailbox("desk"), NewMailbox("other")}
	for index := range total {
		expression := leaf
		if index%3 == 2 {
			expression = `{"any":[` + leaf + `]}`
		}
		plan, err := rule.Compile(rule.Rule{ID: fmt.Sprintf("r%d", index), Name: fmt.Sprintf("signal\t%d\n!", index), Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(expression)})
		if err != nil {
			test.Fatal(err)
		}
		if err := write.Stream(owners[index%2], "EVAL:A", stamp, stamp, plan, rule.Frame{}, current); err != nil {
			test.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		test.Fatal(err)
	}
	if err := file.Close(); err != nil {
		test.Fatal(err)
	}
	file, err = Open(path, 1)
	if err != nil {
		test.Fatal(err)
	}
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	legacy := read("desk", time.Unix(0, 0), 0)
	if len(legacy) != total/2+1 || legacy[0].ID != "a1" || legacy[0].RuleID != "old" || string(legacy[0].Values) != `{"price":42}` {
		test.Fatal("migration lost a receipt")
	}
	seen := make(map[string]bool)
	for offset, owner := range []string{"desk", "other"} {
		all := read(owner, stamp, 0)
		if len(all) != total/2 || len(read(owner, stamp.Add(time.Nanosecond), 0)) != 0 {
			test.Fatal("wrong owner or since boundary")
		}
		for pos, item := range all {
			number := 2*pos + offset
			var evidence rule.Values
			if seen[item.ID] || item.RuleID != fmt.Sprintf("r%d", number) || json.Unmarshal(item.Values, &evidence) != nil || evidence.Price != 6 || evidence.Name != fmt.Sprintf("signal\t%d\n!", number) {
				test.Fatalf("wrong receipt for %s at %d: %+v", owner, pos, item)
			}
			seen[item.ID] = true
		}
		for _, limit := range []int{1, 7, 127, 128, 129, 256, 713, 8499, 9000} {
			if got := read(owner, stamp, limit); !reflect.DeepEqual(got, all[max(0, len(all)-limit):]) {
				test.Fatalf("incorrect tail for %s, limit %d", owner, limit)
			}
		}
	}
}

func TestRejectBrokenBlocks(test *testing.T) {
	for _, data := range []string{"{}", "{}\n", "{}\nmissing", "{}\n\t{}", "{}\nr\t{}\n{}"} {
		if _, err := unpack(nil, Alert{Values: json.RawMessage(data)}, 2, 0); err == nil {
			test.Fatalf("accepted broken block: %q", data)
		}
	}
}

func TestPackedEvidenceBoundaries(test *testing.T) {
	file, err := Open(filepath.Join(test.TempDir(), "packed.db"), 2)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	plan, err := rule.Compile(rule.Rule{ID: "gate", Name: "Price", Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":5}}`)})
	if err != nil {
		test.Fatal(err)
	}
	stamp := time.Unix(100, 0).UTC()
	first, second := NewMailbox("desk"), NewMailbox("other")
	var pool BlockPool
	for round := range 3 {
		write, err := Begin(file.DB)
		if err != nil {
			test.Fatal(err)
		}
		write.Reuse(&pool)
		owners := []*Mailbox{first, second}
		if round == 1 {
			owners[0], owners[1] = second, first
		}
		for _, owner := range owners {
			for _, prior := range []float64{0, 4, 3} {
				prev := rule.Frame{Valid: prior > 0, Price: prior}
				current := rule.Frame{Valid: true, Price: 6 + float64(round)}
				if err := write.Stream(owner, "EVAL:A", stamp, stamp, plan, prev, current); err != nil {
					write.Cancel()
					test.Fatal(err)
				}
			}
		}
		if round == 1 {
			write.Cancel()
		} else if err := write.Commit(); err != nil {
			test.Fatal(err)
		}
	}
	for _, owner := range []string{"desk", "other"} {
		var prices, previous []any
		err := Inbox(test.Context(), file.DB, owner, stamp, 0, func(alert Alert) error {
			var data rule.Values
			if err := json.Unmarshal(alert.Values, &data); err != nil {
				return err
			}
			prices = append(prices, data.Price)
			previous = append(previous, data.Previous["price"])
			return nil
		})
		if err != nil || !reflect.DeepEqual(prices, []any{6., 6., 6., 8., 8., 8.}) || !reflect.DeepEqual(previous, []any{nil, 4., 3., nil, 4., 3.}) {
			test.Fatalf("%s: %v %v %v", owner, prices, previous, err)
		}
	}
	var block []byte
	if err := file.QueryRow(`SELECT details FROM alerts WHERE amount=2 LIMIT 1`).Scan(&block); err != nil {
		test.Fatal(err)
	}
	for length := range len(block) {
		if _, err := unpack(nil, Alert{Values: block[:length]}, 2, 0); err == nil {
			test.Fatalf("accepted truncated block at %d/%d", length, len(block))
		}
	}
	for _, input := range [][]byte{append(block, 0), {2, 0, 0}, []byte(`{`)} {
		if _, err := unpack(nil, Alert{Values: input}, 1, 0); err == nil {
			test.Fatal("accepted invalid data")
		}
	}
}
