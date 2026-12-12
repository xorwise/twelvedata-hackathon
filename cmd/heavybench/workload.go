package main

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	hot         = "EVAL:HEAVY"
	warmHours   = 360
	warmBatch   = 128
	comparisons = 25
	nodes       = 38
)

var intervals = [...]string{"1min", "5min", "1h"}

type workload struct {
	users, rules, plans, requests, batch, fanouts, sidecars int
}

func (load workload) valid() bool {
	return load.rules >= 1 && load.rules <= 10000 && load.users >= 1 && load.users <= load.rules &&
		load.plans >= 1 && load.plans <= load.rules && load.requests >= 1 && load.requests <= 4096 &&
		load.batch >= 3 && load.batch <= 128 && load.requests*load.batch <= 131072 &&
		load.fanouts >= 0 && load.fanouts <= min(64, load.requests) && load.sidecars >= 0 && load.sidecars <= 16 &&
		load.rules*load.fanouts <= 100000 && (1+(load.rules-1)/load.users)*(load.fanouts+1) <= 2000
}

func (load workload) fanout(wave int) bool {
	return (wave+1)*load.fanouts/load.requests != wave*load.fanouts/load.requests
}

type tick struct {
	Symbol string    `json:"symbol"`
	Stamp  time.Time `json:"timestamp"`
	Price  float64   `json:"price"`
}

func (load workload) market() (warm, timed, probe []tick) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	price := func(index int) float64 { return float64(92 + (index*7+index/11)%15) }
	for hour := range warmHours {
		for _, minute := range []int{0, 3, 55} {
			stamp := start.Add(time.Duration(hour*60+minute) * time.Minute)
			warm = append(warm, tick{hot, stamp, price(len(warm))})
		}
	}
	start = start.Add(warmHours * time.Hour)
	for wave := range load.requests {
		for position := range load.batch {
			value := price(len(warm) + len(timed))
			if load.fanout(wave) && position >= load.batch-2 {
				value = float64(123 + position - load.batch)
			}
			timed = append(timed, tick{hot, start.Add(time.Duration(len(timed)) * time.Minute), value})
		}
	}
	last := timed[len(timed)-1]
	next := last.Stamp.Truncate(time.Hour).Add(time.Hour)
	probe = []tick{last, {hot, next, 99}, {hot, next.Add(time.Hour), 110 + 1.0/2048}}
	return warm, timed, probe
}

func coldSymbol(client int) string { return fmt.Sprintf("EVAL:SIDE%d", client) }

func sideTicks(client, wave int) []tick {
	stamp := time.Unix(int64(1700000000+wave), 0).UTC()
	name := coldSymbol(client)
	return []tick{{name, stamp, 100}, {name, stamp.Add(time.Millisecond), 101}}
}

func payload(ticks []tick) []byte {
	return encode(struct {
		Ticks []tick `json:"ticks"`
	}{ticks})
}

func encode(value any) []byte {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}

type object map[string]any

func condition(level float64, heavy bool) json.RawMessage {
	compare := func(left object, op string, value float64) object {
		return object{"left": left, "op": op, "right": object{"value": value}}
	}
	gate := compare(object{"price": object{}}, "gt", level)
	if !heavy {
		return encode(gate)
	}
	var branches []object
	for _, interval := range intervals {
		study := func(name, op string, value float64) object {
			return compare(object{"indicator": object{"name": name, "interval": interval}}, op, value)
		}
		branches = append(branches, object{"all": []object{
			study("sma", "gt", 85), study("ema", "lt", 125),
			{"any": []object{
				{"all": []object{study("roc", "gt", 10), study("rsi", "gt", 65)}},
				{"all": []object{study("roc", "gt", -25), study("rsi", "lte", 100)}},
			}},
			study("macd", "gt", -30), study("bbands", "lt", 155),
		}})
	}
	return encode(object{"all": append(branches, gate)})
}

type subscription struct {
	ID        string          `json:"rule_id,omitempty"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	level     float64
	owner     int
}

func (load workload) subscriptions() []subscription {
	rules := make([]subscription, load.rules+load.sidecars)
	for index := range rules {
		symbol, level := hot, 110+float64(index*load.plans/load.rules)/1024
		if index >= load.rules {
			symbol, level = coldSymbol(index-load.rules), 100
		}
		rules[index] = subscription{Name: fmt.Sprintf("compound-%d", index), Symbols: []string{symbol},
			Condition: condition(level, symbol == hot), level: level, owner: index % load.users}
	}
	return rules
}
