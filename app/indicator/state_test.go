package indicator_test

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

func series(test testing.TB, config string) *indicator.State {
	test.Helper()
	return indicator.New(parse(test, `{"interval":"1min",`+config+`}`))
}

func TestReferenceValuesAndColdStarts(test *testing.T) {
	prices := []float64{10, 13, 9, 15, 12, 11, 14, 16}
	means := []float64{32.0 / 3, 37.0 / 3, 12, 38.0 / 3, 37.0 / 3, 41.0 / 3}
	exponential := []float64{32.0 / 3, 77.0 / 6, 149.0 / 12, 281.0 / 24, 617.0 / 48, 1385.0 / 96}
	weighted := []float64{10.5, 38.0 / 3, 12.5, 12, 38.0 / 3, 14.5}
	band := func(middle []float64, width float64) []float64 {
		results := slices.Clone(middle)
		for index, numerator := range []float64{26, 56, 54, 26, 14, 38} {
			results[index] += width * math.Sqrt(numerator) / 3
		}
		return results
	}
	const macd = `"name":"macd","fast_period":2,"slow_period":4,"signal_period":2,`
	const bands = `"name":"bbands","time_period":3,`
	for _, check := range []struct {
		config string
		want   []float64
	}{
		{`"name":"sma","time_period":3`, means},
		{`"name":"ema","time_period":3`, exponential},
		{`"name":"rsi","time_period":3`, []float64{69.23076923076923, 51.42857142857143, 45.56962025316456, 64.01673640167364, 73.125}},
		{`"name":"roc","time_period":3`, []float64{50, -100.0 / 13, 200.0 / 9, -100.0 / 15, 100.0 / 3}},
		{macd + `"output":"macd"`, []float64{0.15, -0.17666666666666667, 0.6051111111111112, 1.133437037037037}},
		{macd + `"output":"signal"`, []float64{0.2, -0.051111111111111114, 0.38637037037037036, 0.8844148148148148}},
		{macd + `"output":"hist"`, []float64{-0.05, -0.12555555555555556, 0.21874074074074074, 0.24902222222222223}},
		{bands + `"output":"middle"`, means},
		{bands + `"sd":0.5`, band(means, 0.5)},
		{bands + `"output":"upper"`, band(means, 2)},
		{bands + `"output":"lower","sd":1.25`, band(means, -1.25)},
		{bands + `"output":"upper","ma_type":"EMA"`, band(exponential, 2)},
		{bands + `"output":"lower","ma_type":"WMA"`, band(weighted, -2)},
	} {
		state := series(test, check.config)
		if _, ready := state.Value(); ready {
			test.Errorf("%s is ready before first close", check.config)
		}
		for index, price := range prices {
			state.Push(price)
			value, ready := state.Value()
			offset := index + len(check.want) - len(prices)
			if ready != (offset >= 0) {
				test.Fatalf("%s at close %d: unexpected readiness %t", check.config, index+1, ready)
			}
			if ready && math.Abs(value-check.want[offset]) > 1e-12 {
				test.Errorf("%s at close %d: got %.16g, want %.16g", check.config, index+1, value, check.want[offset])
			}
		}
	}
}

func TestStressTransitions(test *testing.T) {
	for _, check := range []struct {
		name      string
		threshold float64
		want      []int
	}{
		{"sma", 105, []int{4, 8}},
		{"ema", 104, []int{4, 7, 10}},
		{"rsi", 58, []int{4, 7, 10}},
		{"roc", 5, []int{4, 7}},
	} {
		for _, interval := range []string{"1min", "5min", "1h"} {
			spec := parse(test, fmt.Sprintf(`{"name":%q,"interval":%q,"time_period":3}`, check.name, interval))
			state := indicator.New(spec)
			var fired []int
			active := false
			for index, close := range []float64{100, 110, 90, 120, 80, 90, 130, 110, 80, 120} {
				state.Push(close)
				value, ready := state.Value()
				if ready && value > check.threshold && !active {
					fired = append(fired, index+1)
				}
				active = ready && value > check.threshold
			}
			if !slices.Equal(fired, check.want) {
				test.Errorf("%s: firings %v, want %v", spec.Key, fired, check.want)
			}
		}
	}
}

func TestEdgeCases(test *testing.T) {
	for _, check := range []struct {
		config string
		prices []float64
		want   float64
	}{
		{`"name":"sma","period":1`, []float64{40, 100}, 100},
		{`"name":"ema","period":1`, []float64{40, 100}, 100},
		{`"name":"rsi","period":2`, []float64{1, 2, 3}, 100},
		{`"name":"rsi","period":2`, []float64{3, 2, 1}, 0},
		{`"name":"rsi","period":2`, []float64{3, 3, 3}, 0},
		{`"name":"rsi","period":1`, []float64{2, 1, 2}, 100},
		{`"name":"roc","period":1`, []float64{0, 100}, 0},
		{`"name":"roc","period":1`, []float64{100, 105}, 5},
		{`"name":"macd","fast":1,"slow":2,"signal":1`, []float64{1, 3}, 1},
		{`"name":"bbands.upper","period":1`, []float64{1, 3}, 3},
		{`"name":"bbands.lower","period":3`, []float64{0.1, 0.1, 0.1}, 0.1},
		{`"name":"sma","period":3`, []float64{0.1, 0.1, 0.1}, 0.1},
	} {
		state := series(test, check.config)
		for _, price := range check.prices {
			state.Push(price)
		}
		for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			state.Push(invalid)
		}
		if got, ready := state.Value(); !ready || got != check.want {
			test.Errorf("%s: got %.18g, ready %t, want %.18g", check.config, got, ready, check.want)
		}
	}
}

func TestRollingPrecision(test *testing.T) {
	const base = 1e12
	const period = 17
	state := series(test, `"name":"bbands.upper","time_period":17`)
	var offsets [period]float64
	for index := range 100000 {
		price := base + float64(index*index%47)/1024
		state.Push(price)
		offsets[index%period] = price - base
		if index < period-1 || index%103 != 0 {
			continue
		}
		var mean, variance float64
		for _, offset := range offsets {
			mean += offset / period
		}
		for _, offset := range offsets {
			variance += (offset - mean) * (offset - mean) / period
		}
		want := base + (mean + 2*math.Sqrt(variance))
		if got, ready := state.Value(); !ready || math.Abs(got-want) > math.Nextafter(want, math.Inf(1))-want {
			test.Fatalf("at close %d: got %.16g, ready %t, want %.16g", index+1, got, ready, want)
		}
	}
}

func TestBollingerMovingAverages(test *testing.T) {
	for _, check := range []struct {
		kind                 string
		period, first        int
		initial, next, final float64
	}{
		{"DEMA", 3, 5, 136.41666666666666, 130.02083333333334, 142.7101572748105},
		{"TEMA", 3, 7, 126.44444444444444, 137.34461805555554, 143.8480631766877},
		{"T3MA", 3, 13, 118.65037750972543, 127.35607016788687, 136.42977435117672},
		{"TRIMA", 3, 3, 115.75, 118.5, 135.75},
		{"TRIMA", 4, 4, 116.33333333333333, 122.16666666666667, 132.66666666666666},
		{"KAMA", 3, 4, 115.7274726971142, 118.38969598819574, 122.51365546824911},
		{"MAMA", 3, 33, 109.9245711025059, 109.72834254738059, 138.34887416370685},
	} {
		state := series(test, fmt.Sprintf(`"name":"bbands","output":"middle_band","period":%d,"ma_type":%q`, check.period, check.kind))
		wants := map[int]float64{check.first: check.initial, check.first + 1: check.next, 64: check.final}
		for index := range 64 {
			state.Push(float64(100 + (index*index*7+index*17)%47))
			value, ready := state.Value()
			if ready != (index+1 >= check.first) {
				test.Fatalf("%s(%d) at close %d: unexpected readiness %t", check.kind, check.period, index+1, ready)
			}
			if want, checkValue := wants[index+1]; checkValue && math.Abs(value-want) > 1e-10 {
				test.Errorf("%s(%d) at close %d: got %.16g, want %.16g", check.kind, check.period, index+1, value, want)
			}
		}
	}
}

func TestCloneRestoreAndBoundedState(test *testing.T) {
	for _, config := range []string{
		`"name":"sma","period":3`, `"name":"roc","period":3`, `"name":"ema","period":3`,
		`"name":"rsi","period":3`, `"name":"macd_hist","fast":2,"slow":4,"signal":3`,
		`"name":"bbands.upper","period":3,"ma_type":"EMA"`, `"name":"bbands.lower","period":3,"ma_type":"WMA"`,
		`"name":"bbands.upper","period":3,"ma_type":"KAMA"`, `"name":"bbands.lower","period":3,"ma_type":"MAMA"`,
		`"name":"bbands.upper","period":3,"ma_type":"T3MA"`, `"name":"bbands.lower","period":3,"ma_type":"TRIMA"`,
	} {
		state := series(test, config)
		for index := range 48 {
			close := 1 + float64(index*index%17)/100
			snapshot, err := json.Marshal(state)
			if err != nil {
				test.Fatal(err)
			}
			var restored indicator.State
			if err := json.Unmarshal(snapshot, &restored); err != nil {
				test.Fatal(err)
			}
			cloned := state.Clone()
			cloned.Push(close)
			if !reflect.DeepEqual(state, &restored) {
				test.Fatalf("%s: mutated original or failed restore: %s", config, snapshot)
			}
			state.Push(close)
			restored.Push(close)
			if !reflect.DeepEqual(state, &restored) || !reflect.DeepEqual(state, cloned) {
				test.Fatalf("%s: clone or restore diverged at %v", config, close)
			}
		}
		allocs := testing.AllocsPerRun(1000, func() {
			state.Push(1.02)
			state.Value()
		})
		if allocs != 0 {
			test.Errorf("%s: %.2f allocations per push", config, allocs)
		}
		snapshot, err := json.Marshal(state)
		if err != nil || len(snapshot) > 2048 {
			test.Errorf("%s: unexpected snapshot size %d, err=%v", config, len(snapshot), err)
		}
	}
}
