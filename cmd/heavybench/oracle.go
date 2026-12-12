package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

func mean(values []float64) float64 {
	var total float64
	for _, value := range values {
		total += value
	}
	return total / float64(len(values))
}

func smooth(values []float64, period int, weight float64) float64 {
	result := mean(values[:period])
	for _, value := range values[period:] {
		result = (1-weight)*result + weight*value
	}
	return result
}

func strength(closes []float64) float64 {
	gains, losses := make([]float64, len(closes)-1), make([]float64, len(closes)-1)
	for index := range gains {
		delta := closes[index+1] - closes[index]
		gains[index], losses[index] = max(delta, 0), max(-delta, 0)
	}
	gain, loss := smooth(gains, 14, 1.0/14), smooth(losses, 14, 1.0/14)
	if gain == 0 {
		return 0
	}
	return 100 * (gain / (gain + loss))
}

func upperBand(window []float64) float64 {
	center := mean(window)
	var squares float64
	for _, value := range window {
		squares += (value - center) * (value - center)
	}
	return center + 2*math.Sqrt(squares/float64(len(window)))
}

func label(name, interval string) string {
	output := name + "?series_type=close&time_period=9"
	switch name {
	case "rsi":
		output = "rsi?series_type=close&time_period=14"
	case "macd":
		output = "macd?fast_period=12&series_type=close&signal_period=9&slow_period=26"
	case "bbands":
		output = "upper_band?ma_type=SMA&sd=2&series_type=close&time_period=20"
	}
	return name + "@" + interval + ":" + output
}

type frame map[string]float64

func snapshot(history []tick) frame {
	last := history[len(history)-1]
	result := frame{"price": last.Price}
	for index, width := range []time.Duration{time.Minute, 5 * time.Minute, time.Hour} {
		var closes []float64
		for position, row := range history[:len(history)-1] {
			if row.Stamp.Truncate(width) != history[position+1].Stamp.Truncate(width) {
				closes = append(closes, row.Price)
			}
		}
		interval, count := intervals[index], len(closes)
		result[label("sma", interval)] = mean(closes[count-9:])
		result[label("ema", interval)] = smooth(closes, 9, 0.2)
		result[label("rsi", interval)] = strength(closes)
		result[label("roc", interval)] = 100 * (closes[count-1] - closes[count-10]) / closes[count-10]
		result[label("macd", interval)] = smooth(closes[14:], 12, 2.0/13) - smooth(closes, 26, 2.0/27)
		result[label("bbands", interval)] = upperBand(closes[count-20:])
	}
	return result
}

type firing struct {
	stamp             time.Time
	previous, current frame
}

func rises(history []tick) []firing {
	var hits []firing
	for index := 1; index < len(history); index++ {
		if history[index-1].Price <= 110 && history[index].Price > 110 {
			hits = append(hits, firing{history[index].Stamp, snapshot(history[:index]), snapshot(history[:index+1])})
		}
	}
	return hits
}

type comparison struct {
	Left  string `json:"left"`
	Op    string `json:"op"`
	Right string `json:"right"`
	Match bool   `json:"match"`
}

type evidence struct {
	Price     float64         `json:"price"`
	Name      string          `json:"name"`
	Current   frame           `json:"current"`
	Previous  frame           `json:"previous"`
	Tests     []comparison    `json:"tests"`
	Condition json.RawMessage `json:"condition"`
}

func (hit firing) explain(rule subscription) evidence {
	result := evidence{hit.current["price"], rule.Name, maps.Clone(hit.current), maps.Clone(hit.previous), nil, rule.Condition}
	add := func(left, op string, level float64, matches bool) {
		right := strconv.FormatFloat(level, 'g', -1, 64)
		result.Current[right], result.Previous[right] = level, level
		result.Tests = append(result.Tests, comparison{left, op, right, matches})
	}
	if rule.Symbols[0] == hot {
		for _, interval := range intervals {
			key := func(name string) string { return label(name, interval) }
			add(key("sma"), "gt", 85, hit.current[key("sma")] > 85)
			add(key("ema"), "lt", 125, hit.current[key("ema")] < 125)
			add(key("roc"), "gt", 10, hit.current[key("roc")] > 10)
			add(key("rsi"), "gt", 65, hit.current[key("rsi")] > 65)
			add(key("roc"), "gt", -25, hit.current[key("roc")] > -25)
			add(key("rsi"), "lte", 100, hit.current[key("rsi")] <= 100)
			add(key("macd"), "gt", -30, hit.current[key("macd")] > -30)
			add(key("bbands"), "lt", 155, hit.current[key("bbands")] < 155)
		}
	}
	add("price", "gt", rule.level, result.Price > rule.level)
	return result
}

func checkFrame(got map[string]*float64, want frame) error {
	if len(got) != len(want) {
		return fmt.Errorf("got %d operands, want %d", len(got), len(want))
	}
	for key, value := range want {
		if got[key] == nil {
			return fmt.Errorf("missing or null %s", key)
		}
		if actual := *got[key]; actual != value && (!strings.ContainsRune(key, '@') || math.Abs(actual-value) > 1e-10) {
			return fmt.Errorf("%s: got %.15g, want %.15g", key, actual, value)
		}
	}
	return nil
}

func sameJSON(left, right []byte) bool {
	if bytes.Equal(left, right) {
		return true
	}
	var first, second any
	return json.Unmarshal(left, &first) == nil && json.Unmarshal(right, &second) == nil && reflect.DeepEqual(first, second)
}

func (want evidence) check(raw json.RawMessage) error {
	var got struct {
		Name              string
		Price             float64
		Tests, Condition  json.RawMessage
		Previous, Current map[string]*float64
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&got); err != nil {
		return err
	}
	if got.Name != want.Name || got.Price != want.Price || !sameJSON(got.Condition, want.Condition) {
		return fmt.Errorf("name, price or condition mismatch for %s", want.Name)
	}
	if !sameJSON(got.Tests, encode(want.Tests)) {
		return fmt.Errorf("invalid comparison trace for %s", want.Name)
	}
	if err := checkFrame(got.Previous, want.Previous); err != nil {
		return fmt.Errorf("previous: %w", err)
	}
	if err := checkFrame(got.Current, want.Current); err != nil {
		return fmt.Errorf("current: %w", err)
	}
	return nil
}
