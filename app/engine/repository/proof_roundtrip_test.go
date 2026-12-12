package repository

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func proofDatabase(test *testing.T) *File {
	test.Helper()
	file, err := Open(filepath.Join(test.TempDir(), "proof.db"), 1)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { _ = file.Close() })
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	return file
}

func proofPlan(test *testing.T, id, expression string) *rule.Plan {
	test.Helper()
	plan, err := rule.Compile(rule.Rule{
		ID: id, Name: id + "\t\"signal\"\n\\<>&\u2028日本語", Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(expression),
	})
	if err != nil {
		test.Fatal(err)
	}
	return plan
}

func TestProofMixedInbox(test *testing.T) {
	const gate = `{"left":{"value":5},"op":"lt","right":{"price":{}}}`
	const crossing = `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":2}}}`
	simple := proofPlan(test, "simple", gate)
	compound := proofPlan(test, "compound", `{"any":[`+crossing+`,`+gate+`]}`)
	changed := proofPlan(test, "changed", `{"all":[`+crossing+`,`+gate+`]}`)
	shifted := proofPlan(test, "shifted", `{"all":[`+crossing+`,`+strings.Replace(gate, "5", "1.23e-7", 1)+`]}`)
	legacy := proofPlan(test, "legacy", `{"any":[`+gate+`]}`)
	key := compound.Indicators[0].Key
	prev := rule.Frame{Valid: true, Price: 8, Values: map[string]float64{key: 8}}
	invalid := rule.Frame{Price: 42, Values: map[string]float64{key: 42}}
	current := rule.Frame{Valid: true, Price: 11, Values: map[string]float64{key: 9.5}}
	missing := rule.Frame{Valid: true, Price: 11}
	next := rule.Frame{Valid: true, Price: 12, Values: map[string]float64{key: 10}}
	receipts := []struct {
		id            string
		plan          *rule.Plan
		prev, current rule.Frame
	}{
		{"a1", compound, invalid, missing},
		{"a1.1", simple, prev, current},
		{"a1.2", legacy, prev, current},
		{"a1.3", changed, prev, current},
		{"a1.4", shifted, prev, current},
		{"a1.5", compound, prev, current},
		{"a2", compound, prev, next},
		{"a2.1", simple, invalid, next},
		{"a2.2", compound, invalid, next},
	}
	file := proofDatabase(test)
	write, err := Begin(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	defer write.Cancel()
	box := NewMailbox("desk")
	triggered, detected := time.Unix(100, 1).UTC(), time.Unix(100, 2).UTC()
	var pool BlockPool
	write.Reuse(&pool)
	var evidence rule.Evidence
	for _, receipt := range receipts {
		if !receipt.plan.Match(receipt.prev, receipt.current) {
			test.Fatalf("fixture %s does not fire", receipt.id)
		}
		if receipt.plan == legacy {
			data, err := json.Marshal(legacy.Explain(receipt.prev, receipt.current))
			if err != nil {
				test.Fatal(err)
			}
			entry := &write.event.blocks[box.slot]
			entry.data = appendText(entry.data, legacy.Rule.ID)
			entry.data = appendText(append(entry.data, 0), string(data))
			entry.count++
			continue
		}
		previous, latest := evidence.Frames()
		if !reflect.DeepEqual(previous, receipt.prev) || !reflect.DeepEqual(latest, receipt.current) {
			evidence.Reset(receipt.prev, receipt.current)
		}
		if err := write.Fired(box, "EVAL:A", triggered, detected, receipt.plan, &evidence); err != nil {
			test.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		test.Fatal(err)
	}
	for limit := range len(receipts) + 2 {
		index := 0
		if limit > 0 {
			index = max(0, len(receipts)-limit)
		}
		err := Inbox(test.Context(), file.DB, "desk", detected, limit, func(alert Alert) error {
			if index >= len(receipts) {
				test.Fatalf("limit %d: extra alert %s", limit, alert.ID)
			}
			want := receipts[index]
			if alert.ID != want.id || alert.RuleID != want.plan.Rule.ID || alert.Symbol != "EVAL:A" || alert.Triggered != triggered || alert.Detected != detected {
				test.Fatalf("limit %d: expected %s/%s, got %+v", limit, want.id, want.plan.Rule.ID, alert)
			}
			var got rule.Values
			if err := json.Unmarshal(alert.Values, &got); err != nil {
				return err
			}
			if expected := want.plan.Explain(want.prev, want.current); !reflect.DeepEqual(got, expected) {
				test.Fatalf("limit %d, alert %s: got %+v, want %+v", limit, alert.ID, got, expected)
			}
			index++
			return nil
		})
		if err != nil || index != len(receipts) {
			test.Fatalf("limit %d stopped at %d: %v", limit, index, err)
		}
	}
	var block []byte
	var count int
	if err := file.QueryRow(`SELECT details,amount FROM alerts WHERE id=1`).Scan(&block, &count); err != nil {
		test.Fatal(err)
	}
	if count != 6 || len(block) < 19 || block[17] != compoundProof {
		test.Fatal("expected a mixed block starting with a compound proof")
	}
	for length := range len(block) {
		if _, err := unpack(nil, Alert{Values: block[:length]}, count, count-1); err == nil {
			test.Fatalf("accepted truncated mixed block at %d/%d", length, len(block))
		}
	}
	condition := bytes.Index(block, compound.Rule.Condition)
	if condition < 0 {
		test.Fatal("first proof missing its base condition")
	}
	for _, offset := range []int{18, condition} {
		broken := bytes.Clone(block)
		broken[offset] = 0
		if _, err := unpack(nil, Alert{Values: broken}, count, count-1); !errors.Is(err, errBlock) {
			test.Fatalf("corrupt skipped proof at offset %d: %v", offset, err)
		}
	}
}

func TestProofExpansionFlush(test *testing.T) {
	const leaf = `{"left":{"price":{}},"op":"gt","right":{"value":5}}`
	plan := proofPlan(test, "large", `{"all":[`+strings.Repeat(leaf+`,`, 63)+leaf+`]}`)
	file := proofDatabase(test)
	write, err := Begin(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	defer write.Cancel()
	stamp := time.Unix(100, 0).UTC()
	box := NewMailbox("desk")
	current := rule.Frame{Valid: true, Price: 6}
	for range blockSize {
		if err := write.Stream(box, "EVAL:A", stamp, stamp, plan, rule.Frame{}, current); err != nil {
			test.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		test.Fatal(err)
	}
	var count int
	var block []byte
	if err := file.QueryRow(`SELECT amount,details FROM alerts WHERE id=1`).Scan(&count, &block); err != nil {
		test.Fatal(err)
	}
	if count < 2 || count >= blockSize || len(block) >= maxBlockSize {
		test.Fatalf("expected an expansion-triggered flush, got %d entries in %d bytes", count, len(block))
	}
	limit := blockSize - count + 1
	want := plan.Explain(rule.Frame{}, current)
	seen := 0
	err = Inbox(test.Context(), file.DB, "desk", stamp, limit, func(alert Alert) error {
		var got rule.Values
		if err := json.Unmarshal(alert.Values, &got); err != nil {
			return err
		}
		if !reflect.DeepEqual(got, want) {
			test.Fatalf("incorrect proof after expansion flush: %s", alert.ID)
		}
		seen++
		return nil
	})
	if err != nil || seen != limit {
		test.Fatalf("read %d of %d receipts: %v", seen, limit, err)
	}
	var proof proofColumns
	var evidence rule.Evidence
	evidence.Reset(rule.Frame{}, current)
	oversized := proof.encode(appendText(block, plan.Rule.ID), plan, &evidence)
	if _, err := unpack(nil, Alert{Values: oversized}, count+1, count); !errors.Is(err, errBlock) {
		test.Fatalf("extra proof past the expansion limit: %v", err)
	}
}

func TestProofLongDeltas(test *testing.T) {
	head, tail := strings.Repeat("a", 193), strings.Repeat("z", 321)
	base := []byte(head + "old" + tail)
	for _, middle := range []string{"new value", "", "x", "x"} {
		next := []byte(head + middle + tail)
		body := payload(delta(nil, base, next))
		if len(body) > len(middle)+5 {
			test.Fatalf("common prefix or suffix not reused: %d bytes for %q", len(body), middle)
		}
		got, err := body.expand([]byte("prefix:"), &base)
		if err != nil || len(body) != 0 || !bytes.Equal(base, next) || !bytes.Equal(got, append([]byte("prefix:"), next...)) {
			test.Fatalf("delta for %q did not round-trip: %v", middle, err)
		}
	}
}

func TestProofInvalidLengths(test *testing.T) {
	for _, size := range []uint64{maxColumn + 1, math.MaxUint64} {
		body := payload(binary.AppendUvarint(nil, size))
		if _, ok := body.number(); ok {
			test.Fatalf("accepted length %d", size)
		}
	}
	for _, body := range []payload{
		{}, {0x80}, {0, 0x80}, {0, 0, 0x80}, bytes.Repeat([]byte{0xff}, 11),
		{4, 0, 0}, {0, 4, 0}, {2, 2, 0}, {0, 0, 2, 'x'},
	} {
		base := []byte("abc")
		input := body
		if _, err := input.expand(nil, &base); !errors.Is(err, errBlock) {
			test.Fatalf("invalid delta %x: %v", body, err)
		}
	}
	base := make([]byte, maxColumn)
	body := payload(binary.AppendUvarint(nil, maxColumn))
	body = append(body, 0, 1, 'x')
	if _, err := body.expand(nil, &base); !errors.Is(err, errBlock) {
		test.Fatalf("expanded column larger than %d bytes: %v", maxColumn, err)
	}
}
