package indicator

import "math"

type hilbert [6]float64

func (filter *hilbert) push(value, scale float64) float64 {
	output := 0.0962*(value-filter[5]) + 0.5769*(filter[1]-filter[3])
	copy(filter[1:], filter[:5])
	filter[0] = value
	return scale * output
}

type mesa struct {
	Seen        int
	Prices      [3]float64
	Detrend     hilbert
	Quadrature  hilbert
	AdvanceIn   hilbert
	AdvanceQuad hilbert
	InPhase     float64
	Quad        float64
	Real        float64
	Imaginary   float64
	Period      float64
	Phase       float64
	Level       float64
}

func (adaptive *mesa) push(close float64) (float64, bool) {
	prices := &adaptive.Prices
	smoothed := (4*close + 3*prices[0] + 2*prices[1] + prices[2]) / 10
	prices[2], prices[1], prices[0] = prices[1], prices[0], close
	adaptive.Seen = min(33, adaptive.Seen+1)
	if adaptive.Seen <= 12 {
		return 0, false
	}
	scale := 0.075*adaptive.Period + 0.54
	detrended := adaptive.Detrend.push(smoothed, scale)
	inPhase := adaptive.Quadrature[2]
	quad := adaptive.Quadrature.push(detrended, scale)
	advancedIn := adaptive.AdvanceIn.push(inPhase, scale)
	advancedQuad := adaptive.AdvanceQuad.push(quad, scale)
	phase := 0.0
	if inPhase != 0 {
		phase = math.Atan(quad/inPhase) * (180 / math.Pi)
	}
	alpha := max(0.05, 0.5/max(1, adaptive.Phase-phase))
	adaptive.Phase = phase
	adaptive.Level = alpha*close + (1-alpha)*adaptive.Level
	adaptive.updateCycle(inPhase-advancedQuad, quad+advancedIn)
	return adaptive.Level, adaptive.Seen == 33
}

func (adaptive *mesa) updateCycle(inPhase, quad float64) {
	inPhase = 0.2*inPhase + 0.8*adaptive.InPhase
	quad = 0.2*quad + 0.8*adaptive.Quad
	real := inPhase*adaptive.InPhase + quad*adaptive.Quad
	imaginary := inPhase*adaptive.Quad - quad*adaptive.InPhase
	adaptive.InPhase, adaptive.Quad = inPhase, quad
	adaptive.Real = 0.2*real + 0.8*adaptive.Real
	adaptive.Imaginary = 0.2*imaginary + 0.8*adaptive.Imaginary
	period := adaptive.Period
	if adaptive.Real != 0 && adaptive.Imaginary != 0 {
		period = 2 * math.Pi / math.Atan(adaptive.Imaginary/adaptive.Real)
	}
	period = max(0.67*adaptive.Period, min(1.5*adaptive.Period, period))
	adaptive.Period = 0.2*max(6, min(50, period)) + 0.8*adaptive.Period
}
