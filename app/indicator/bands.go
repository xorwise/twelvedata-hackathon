package indicator

import (
	"math"
	"strconv"
)

type bands struct {
	Width    float64
	Kind     string
	Squares  sum       `json:",omitzero"`
	Weighted sum       `json:",omitzero"`
	Recent   sum       `json:",omitzero"`
	Stages   []average `json:",omitempty"`
	KAMA     *kaufman  `json:",omitempty"`
	MAMA     *mesa     `json:",omitempty"`
}

func newBands(spec Spec, period int) *bands {
	band := &bands{Kind: spec.Params["ma_type"]}
	if spec.Output != "middle_band" {
		band.Width, _ = strconv.ParseFloat(spec.Params["sd"], 64)
		if spec.Output == "lower_band" {
			band.Width = -band.Width
		}
	}
	switch band.Kind {
	case "KAMA":
		band.KAMA = &kaufman{}
	case "MAMA":
		band.MAMA = &mesa{}
	case "EMA", "DEMA", "TEMA", "T3MA":
		depth := map[string]int{"EMA": 1, "DEMA": 2, "TEMA": 3, "T3MA": 6}[band.Kind]
		band.Stages = make([]average, depth)
		for index := range band.Stages {
			band.Stages[index].Period = period
		}
	}
	return band
}

func (band *bands) push(ring *window, before sum, previous, close float64, full bool) (float64, bool) {
	period := len(ring.Prices)
	if period == 1 {
		return close, true
	}
	if band.Width != 0 {
		band.Squares.addProduct(-previous, previous)
		band.Squares.addProduct(close, close)
	}
	mean := ring.Total.dividedBy(period).value()
	middle, ready := mean, true
	switch band.Kind {
	case "WMA":
		if full {
			band.Weighted.add(-before.High)
			band.Weighted.add(-before.Low)
		}
		band.Weighted.addProduct(float64(ring.Filled), close)
		middle = band.Weighted.dividedBy(period * (period + 1) / 2).value()
	case "TRIMA":
		middle = band.triangular(ring, before, close)
	case "KAMA":
		middle, ready = band.KAMA.push(ring, previous, close, full)
	case "MAMA":
		middle, ready = band.MAMA.push(close)
	case "EMA", "DEMA", "TEMA", "T3MA":
		middle, ready = band.cascade(close)
	}
	if ring.Filled < period || !ready {
		return 0, false
	}
	if band.Width == 0 {
		return middle, true
	}
	return middle + band.Width*band.deviation(ring.Total, mean, period), true
}

func (band *bands) deviation(total sum, mean float64, period int) float64 {
	centered := band.Squares
	centered.addProduct(-mean, total.High)
	centered.addProduct(-mean, total.Low)
	total.addProduct(-mean, float64(period))
	centered.addProduct(-mean, total.value())
	return math.Sqrt(max(0, centered.value()/float64(period)))
}

func (band *bands) triangular(ring *window, before sum, close float64) float64 {
	period := len(ring.Prices)
	midpoint := ring.lag(period / 2)
	band.Weighted.add(-before.High)
	band.Weighted.add(-before.Low)
	band.Weighted.add(2 * band.Recent.High)
	band.Weighted.add(2 * band.Recent.Low)
	if period%2 == 0 {
		band.Weighted.add(-midpoint)
	}
	band.Weighted.add(close)
	band.Recent.add(-midpoint)
	band.Recent.add(close)
	return band.Weighted.dividedBy((period + 1) / 2 * (period/2 + 1)).value()
}

func (band *bands) cascade(close float64) (float64, bool) {
	var levels [6]float64
	for index := range band.Stages {
		stage := &band.Stages[index]
		if !stage.pushEMA(close) {
			return 0, false
		}
		close = stage.Level.value()
		levels[index] = close
	}
	switch band.Kind {
	case "DEMA":
		return 2*levels[0] - levels[1], true
	case "TEMA":
		return 3*(levels[0]-levels[1]) + levels[2], true
	case "T3MA":
		for end := 5; end > 2; end-- {
			for index := 2; index < end; index++ {
				levels[index] += 0.7 * (levels[index] - levels[index+1])
			}
		}
		return levels[2], true
	default:
		return levels[0], true
	}
}

type kaufman struct {
	Volatility sum
	Level      float64
}

func (adaptive *kaufman) push(ring *window, previous, close float64, full bool) (float64, bool) {
	if ring.Filled > 1 {
		adaptive.Volatility.add(math.Abs(close - ring.lag(1)))
	}
	if !full {
		adaptive.Level = close
		return 0, false
	}
	efficiency := 1.0
	if volatility := adaptive.Volatility.value(); volatility > 0 {
		efficiency = min(1, math.Abs(close-previous)/volatility)
	}
	alpha := 2.0/31 + efficiency*(2.0/3-2.0/31)
	adaptive.Level += alpha * alpha * (close - adaptive.Level)
	adaptive.Volatility.add(-math.Abs(ring.Prices[ring.Next] - previous))
	return adaptive.Level, true
}
