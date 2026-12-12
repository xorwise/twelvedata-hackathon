package indicator

import (
	"math"
	"slices"
)

type State struct {
	Output  string    `json:"output"`
	Current float64   `json:"current"`
	Ready   bool      `json:"ready"`
	Window  *window   `json:"window,omitempty"`
	Bands   *bands    `json:"bands,omitempty"`
	EMA     *average  `json:"ema,omitempty"`
	RSI     *strength `json:"rsi,omitempty"`
	MACD    *macd     `json:"macd,omitempty"`
}

func New(spec Spec) *State {
	state := &State{Output: spec.Output}
	period := spec.period("time_period")
	switch spec.Name {
	case "sma", "roc", "bbands":
		state.Window = &window{Prices: make([]float64, period)}
		if spec.Name == "bbands" {
			state.Bands = newBands(spec, period)
		}
	case "ema":
		state.EMA = &average{Period: period}
	case "rsi":
		state.RSI = &strength{Gains: average{Period: period}, Losses: average{Period: period}}
	case "macd":
		state.MACD = &macd{
			Fast:   average{Period: spec.period("fast_period")},
			Slow:   average{Period: spec.period("slow_period")},
			Signal: average{Period: spec.period("signal_period")},
		}
	}
	return state
}

func (state *State) Clone() *State {
	cloned := *state
	cloned.Window = clone(state.Window)
	if cloned.Window != nil {
		cloned.Window.Prices = slices.Clone(state.Window.Prices)
	}
	cloned.Bands = clone(state.Bands)
	if cloned.Bands != nil {
		cloned.Bands.Stages = slices.Clone(state.Bands.Stages)
		cloned.Bands.KAMA = clone(state.Bands.KAMA)
		cloned.Bands.MAMA = clone(state.Bands.MAMA)
	}
	cloned.EMA = clone(state.EMA)
	cloned.RSI = clone(state.RSI)
	cloned.MACD = clone(state.MACD)
	return &cloned
}

func clone[Item any](source *Item) *Item {
	if source == nil {
		return nil
	}
	cloned := *source
	return &cloned
}

func (state *State) Value() (float64, bool) {
	return state.Current, state.Ready
}

func (state *State) Push(close float64) {
	if math.IsNaN(close) || math.Abs(close) > 1e150 {
		return
	}
	switch {
	case state.Window != nil:
		state.Current, state.Ready = state.pushWindow(close)
	case state.EMA != nil:
		state.Ready = state.EMA.pushEMA(close)
		state.Current = state.EMA.Level.value()
	case state.RSI != nil:
		state.Current, state.Ready = state.RSI.push(close)
	case state.MACD != nil:
		state.Current, state.Ready = state.MACD.push(close, state.Output)
	}
	if !state.Ready || math.IsNaN(state.Current) || math.IsInf(state.Current, 0) {
		state.Current, state.Ready = 0, false
	}
}

type sum struct {
	High float64
	Low  float64 `json:",omitempty"`
}

func (total *sum) add(value float64) {
	next := total.High + value
	part := next - total.High
	remainder := (total.High - (next - part)) + (value - part) + total.Low
	total.High = next + remainder
	total.Low = remainder - (total.High - next)
}

func (total *sum) addProduct(first, second float64) {
	product := float64(first * second)
	total.add(product)
	total.add(math.FMA(first, second, -product))
}

func (total sum) dividedBy(count int) sum {
	divisor := float64(count)
	quotient := total.High / divisor
	remainder := math.FMA(-quotient, divisor, total.High) + total.Low
	return sum{High: quotient, Low: remainder / divisor}
}

func (total sum) value() float64 {
	return total.High + total.Low
}

type window struct {
	Prices []float64
	Next   int
	Filled int
	Total  sum `json:",omitzero"`
}

func (state *State) pushWindow(close float64) (float64, bool) {
	ring := state.Window
	period := len(ring.Prices)
	full := ring.Filled == period
	previous := ring.Prices[ring.Next]
	ring.Prices[ring.Next] = close
	ring.Next = (ring.Next + 1) % period
	if !full {
		ring.Filled++
	}
	if state.Output == "roc" {
		if !full || previous == 0 {
			return 0, full
		}
		return (close - previous) * 100 / previous, true
	}
	before := ring.Total
	ring.Total.add(-previous)
	ring.Total.add(close)
	if state.Bands == nil {
		return ring.Total.dividedBy(period).value(), ring.Filled == period
	}
	return state.Bands.push(ring, before, previous, close, full)
}

func (ring *window) lag(bars int) float64 {
	period := len(ring.Prices)
	return ring.Prices[(ring.Next+period-1-bars)%period]
}
