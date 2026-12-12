package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

type profile struct {
	users, symbols, layers, burst int
}

var profiles = map[string]profile{
	"quick":  {10, 20, 10, 100},
	"peer":   {200, 600, 6, 200},
	"stress": {200, 500, 20, 2000},
}

type binding struct {
	user   int
	id     string
	always bool
}

func symbol(index int) string { return fmt.Sprintf("SIM%03d", index) }

func (server api) createRule(ctx context.Context, user, number int, name, op string, threshold int) (string, error) {
	body := fmt.Sprintf(`{"name":"rule-%d","symbols":[%q],"condition":{"left":{"price":{}},"op":%q,"right":{"value":%d}}}`, number, name, op, threshold)
	var result struct {
		ID string `json:"rule_id"`
	}
	err := server.request(ctx, fmt.Sprintf("/users/%d/rules", user), body, &result)
	return result.ID, err
}

func (size profile) register(ctx context.Context, server api) ([][]binding, error) {
	rules := make([][]binding, size.symbols)
	ids := make(map[string]bool)
	for number := range size.symbols * size.layers {
		user, layer := number%size.users, number/size.symbols
		index := (number + 7*layer) % size.symbols
		level := layer % 10
		op, threshold := "gt", 0
		if level != 0 {
			threshold = 100 + level
			if level%2 == 1 {
				op = "crosses_above"
			}
		}
		id, err := server.createRule(ctx, user, number, symbol(index), op, threshold)
		if err != nil {
			return nil, fmt.Errorf("rule %d: %w", number, err)
		}
		if id == "" || ids[id] {
			return nil, fmt.Errorf("empty or repeated rule ID at rule %d", number)
		}
		ids[id] = true
		rules[index] = append(rules[index], binding{user, id, level == 0})
	}
	return rules, nil
}

type alertKey struct {
	user         int
	rule, symbol string
	nanos        int64
	price        int
}

type frame struct {
	wire               []byte
	sent, lower, upper time.Time
}

type workload struct {
	frames []frame
	want   map[alertKey]int
}

const (
	epochMS = 1_700_000_000_000
	rounds  = 20
)

type quote struct {
	index, ordinal, price int
	rise                  bool
}

func quoteAt(position, symbols int) quote {
	round, slot := position/(3*symbols), position%(3*symbols)
	index, ordinal := slot, round
	hot := symbols / 10
	if slot < hot {
		ordinal = round * 21
	} else if slot >= symbols {
		index = (slot - symbols) % hot
		ordinal = round*21 + 1 + (slot-symbols)/hot
	}
	phase, rising := round%rounds, 1+index%16
	price := 90 + ordinal%5
	if phase >= rising && phase < rising+3 {
		price += 20
	}
	return quote{index, ordinal, price, slot < symbols && phase == rising}
}

func (tick quote) millis() int64 { return epochMS + int64(tick.ordinal/2) }

func (tick quote) encode(buffer []byte, name string) []byte {
	return fmt.Appendf(buffer, `{"event":"price","symbol":%q,"timestamp":%d,"price":%d}`, name, tick.millis(), tick.price)
}

func generate(rules [][]binding, cycles int) workload {
	count := len(rules)
	load := workload{make([]frame, 0, cycles*rounds*3*count), make(map[alertKey]int)}
	for position := range cycles * rounds * 3 * count {
		tick := quoteAt(position, count)
		name := symbol(tick.index)
		if tick.ordinal == 0 || tick.rise {
			for _, rule := range rules[tick.index] {
				if rule.always == (tick.ordinal == 0) {
					key := alertKey{rule.user, rule.id, name, tick.millis() * 1_000_000, tick.price}
					load.want[key] = position
				}
			}
		}
		load.frames = append(load.frames, frame{wire: tick.encode(nil, name)})
	}
	return load
}

type alert struct {
	ID        string    `json:"alert_id"`
	Rule      string    `json:"rule_id"`
	Symbol    string    `json:"symbol"`
	Triggered time.Time `json:"triggered_at"`
	Detected  time.Time `json:"detected_at"`
	Values    struct{ Price int }
}

func percentiles(samples []time.Duration) string {
	if len(samples) == 0 {
		return "n/a"
	}
	slices.Sort(samples)
	at := func(pct int) int64 { return samples[(len(samples)*pct-1)/100].Microseconds() }
	return fmt.Sprintf("n=%d p50=%d p95=%d p99=%d max=%d", len(samples), at(50), at(95), at(99), at(100))
}

func (load workload) verify(ctx context.Context, server api, users, committed int) error {
	seen := make(map[alertKey]bool)
	ids := make(map[string]bool)
	var detected, lower, upper []time.Duration
	var extra, duplicates, badIDs int
	for user := range users {
		var inbox struct{ Alerts []alert }
		if err := server.request(ctx, fmt.Sprintf("/users/%d/alerts", user), "", &inbox); err != nil {
			return err
		}
		for _, row := range inbox.Alerts {
			if row.ID == "" || ids[row.ID] {
				badIDs++
			}
			ids[row.ID] = true
			key := alertKey{user, row.Rule, row.Symbol, row.Triggered.UnixNano(), row.Values.Price}
			if seen[key] {
				duplicates++
				continue
			}
			seen[key] = true
			position, ok := load.want[key]
			if !ok {
				extra++
				continue
			}
			tick := load.frames[position]
			delay := row.Detected.Sub(tick.sent)
			if delay < 0 || delay > tick.upper.Sub(tick.sent) {
				return fmt.Errorf("inconsistent send/detect/commit times at frame %d", position)
			}
			detected = append(detected, delay)
			lower = append(lower, max(delay, tick.lower.Sub(tick.sent)))
			upper = append(upper, tick.upper.Sub(tick.sent))
		}
	}
	missing := len(load.want) - len(detected)
	fmt.Printf("after_restart expected=%d matched=%d missing=%d extra=%d duplicate=%d invalid_ids=%d\n", len(load.want), len(detected), missing, extra, duplicates, badIDs)
	if missing+extra+duplicates+badIDs != 0 || committed != len(load.want) {
		return errors.New("alert mismatch")
	}
	fmt.Println("send_to_detect_us", percentiles(detected))
	fmt.Println("send_to_commit_lower_us", percentiles(lower))
	fmt.Println("send_to_commit_upper_us", percentiles(upper))
	return nil
}
