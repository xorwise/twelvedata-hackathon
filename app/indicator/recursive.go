package indicator

type average struct {
	Period int
	Seen   int
	Level  sum
}

func (avg *average) pushEMA(close float64) bool {
	return avg.push(close, 2/float64(avg.Period+1))
}

func (avg *average) push(value, alpha float64) bool {
	if avg.Period == 1 {
		avg.Seen, avg.Level = 1, sum{High: value}
		return true
	}
	if avg.Seen < avg.Period {
		avg.Seen++
		avg.Level.add(value)
		if avg.Seen < avg.Period {
			return false
		}
		avg.Level = avg.Level.dividedBy(avg.Period)
		return true
	}
	avg.Level.addProduct(alpha, (value-avg.Level.High)-avg.Level.Low)
	return true
}

type strength struct {
	Started  bool
	Previous float64
	Gains    average
	Losses   average
}

func (rsi *strength) push(close float64) (float64, bool) {
	change := close - rsi.Previous
	rsi.Previous = close
	if !rsi.Started {
		rsi.Started = true
		return 0, false
	}
	alpha := 1 / float64(rsi.Gains.Period)
	rsi.Gains.push(max(change, 0), alpha)
	if !rsi.Losses.push(max(-change, 0), alpha) {
		return 0, false
	}
	gain, loss := rsi.Gains.Level.value(), rsi.Losses.Level.value()
	if gain <= 0 {
		return 0, true
	}
	if loss <= 0 {
		return 100, true
	}
	return 100 * (gain / (gain + loss)), true
}

type macd struct {
	Fast   average
	Slow   average
	Signal average
}

func (moving *macd) push(close float64, output string) (float64, bool) {
	if moving.Slow.Period-moving.Slow.Seen <= moving.Fast.Period {
		moving.Fast.pushEMA(close)
	}
	if !moving.Slow.pushEMA(close) {
		return 0, false
	}
	fast, slow := moving.Fast.Level, moving.Slow.Level
	line := (fast.High - slow.High) + (fast.Low - slow.Low)
	if !moving.Signal.pushEMA(line) {
		return 0, false
	}
	switch output {
	case "macd_signal":
		return moving.Signal.Level.value(), true
	case "macd_hist":
		return (line - moving.Signal.Level.High) - moving.Signal.Level.Low, true
	default:
		return line, true
	}
}
