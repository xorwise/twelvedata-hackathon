package rule

import (
	"encoding/json"
	"math"
	"strconv"
)

type Frame struct {
	Valid  bool               `json:"valid"`
	Price  float64            `json:"price"`
	Values map[string]float64 `json:"values,omitempty"`
}

func (item operand) read(frame Frame) (float64, bool) {
	if !frame.Valid {
		return 0, false
	}
	switch item.key {
	case "":
		return item.constant, true
	case "price":
		return frame.Price, true
	default:
		value, ok := frame.Values[item.key]
		return value, ok && !math.IsNaN(value) && !math.IsInf(value, 0)
	}
}

type PriceGate struct {
	Level    float64
	Op       string
	Reversed bool
}

func (plan *Plan) Gate() (PriceGate, bool) {
	return plan.gate, len(plan.nodes) == 1 && plan.gate.Op != ""
}

func (plan *Plan) RequiredGate() (PriceGate, bool) {
	return plan.gate, plan.gate.Op != ""
}

func (gate PriceGate) Boundary() (rising, inclusive bool) {
	operation := comparisons[gate.Op]
	return operation.below == gate.Reversed, operation.inclusive
}

func (plan *Plan) Size() int { return len(plan.nodes) }

func (plan *Plan) Match(prev, current Frame) bool {
	return current.Valid && len(plan.nodes) > 0 && plan.test(0, prev, current, nil)
}

func (plan *Plan) test(index int, prev, current Frame, trace *[]Test) bool {
	entry := plan.nodes[index]
	if entry.op == "all" || entry.op == "any" {
		all := entry.op == "all"
		result := all
		for child := index + 1; child < entry.end; child = plan.nodes[child].end {
			if plan.test(child, prev, current, trace) != all {
				result = !all
				if trace == nil {
					break
				}
			}
		}
		return result
	}
	left, right := plan.operands[entry.left], plan.operands[entry.right]
	match := entry.comparison.matches(left, right, prev, current)
	if trace != nil {
		*trace = append(*trace, Test{left.label, entry.op, right.label, match})
	}
	return match
}

func (op comparison) matches(left, right operand, prev, current Frame) bool {
	if op.below {
		left, right = right, left
	}
	lhs, leftOK := left.read(current)
	rhs, rightOK := right.read(current)
	if !leftOK || !rightOK {
		return false
	}
	if !op.crossing {
		return lhs > rhs || (op.inclusive && lhs == rhs)
	}
	if lhs <= rhs {
		return false
	}
	oldLeft, leftOK := left.read(prev)
	oldRight, rightOK := right.read(prev)
	return leftOK && rightOK && oldLeft <= oldRight
}

type Test struct {
	Left  string `json:"left"`
	Op    string `json:"op"`
	Right string `json:"right"`
	Match bool   `json:"match"`
}

type News struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	URL   string `json:"url,omitempty"`
}

type Values struct {
	Price     float64         `json:"price"`
	Name      string          `json:"name"`
	Current   map[string]any  `json:"current"`
	Previous  map[string]any  `json:"previous"`
	Tests     []Test          `json:"tests"`
	Condition json.RawMessage `json:"condition"`
	News      *News           `json:"news,omitempty"`
}

func (plan *Plan) Explain(prev, current Frame) Values {
	values := Values{Price: current.Price, Name: plan.Rule.Name, Condition: plan.Rule.Condition, Current: plan.snapshot(current), Previous: plan.snapshot(prev)}
	if len(plan.nodes) > 0 {
		plan.test(0, prev, current, &values.Tests)
	}
	return values
}

func (gate PriceGate) AppendFiring(dst []byte, name string, prev, current Frame) ([]byte, error) {
	level := strconv.FormatFloat(gate.Level, 'g', -1, 64)
	left, right := "price", level
	if gate.Reversed {
		left, right = right, left
	}
	metadata, err := json.Marshal(struct {
		Name  string  `json:"name"`
		Tests [1]Test `json:"tests"`
	}{name, [1]Test{{left, gate.Op, right, true}}})
	if err != nil {
		return nil, err
	}
	number, err := json.Marshal(gate.Level)
	if err != nil {
		return nil, err
	}
	dst = append(dst, metadata[:len(metadata)-1]...)
	dst = append(dst, `,"condition":{"left":`...)
	dst = appendGateOperand(dst, number, gate.Reversed)
	dst = append(dst, `,"op":"`...)
	dst = append(dst, gate.Op...)
	dst = append(dst, `","right":`...)
	dst = appendGateOperand(dst, number, !gate.Reversed)
	dst = append(dst, '}')
	dst = append(dst, `,"price":`...)
	dst = strconv.AppendFloat(dst, current.Price, 'g', -1, 64)
	dst = append(dst, `,"current":`...)
	dst = appendPrices(dst, level, current)
	dst = append(dst, `,"previous":`...)
	dst = appendPrices(dst, level, prev)
	return append(dst, '}'), nil
}

func appendGateOperand(dst, number []byte, constant bool) []byte {
	if !constant {
		return append(dst, `{"price":{}}`...)
	}
	dst = append(dst, `{"value":`...)
	dst = append(dst, number...)
	return append(dst, '}')
}

func appendPrices(dst []byte, level string, frame Frame) []byte {
	dst = append(dst, `{"`...)
	dst = append(dst, level...)
	dst = append(dst, `":`...)
	if !frame.Valid {
		return append(dst, `null,"price":null}`...)
	}
	dst = append(dst, level...)
	dst = append(dst, `,"price":`...)
	dst = strconv.AppendFloat(dst, frame.Price, 'g', -1, 64)
	return append(dst, '}')
}

func (plan *Plan) snapshot(frame Frame) map[string]any {
	snapshot := make(map[string]any, len(plan.operands))
	for _, item := range plan.operands {
		value, ok := item.read(frame)
		if ok {
			snapshot[item.label] = value
		} else {
			snapshot[item.label] = nil
		}
	}
	return snapshot
}
