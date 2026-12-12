package rule

import (
	"encoding/json"
	"slices"
	"strconv"
)

type span struct{ start, end int }

func (plan *Plan) appendLabel(dst []byte, index int) []byte {
	if plan.labels != nil {
		return append(dst, plan.labels[index]...)
	}
	label, _ := json.Marshal(plan.operands[index].label)
	return append(dst, label...)
}

func (plan *Plan) AppendSnapshot(dst []byte, frame Frame) []byte {
	dst, _ = plan.appendSnapshot(dst, frame)
	return dst
}

func (plan *Plan) appendSnapshot(dst []byte, frame Frame) ([]byte, span) {
	var parameter span
	dst = append(dst, '{')
	for index, item := range plan.operands {
		if index != 0 {
			dst = append(dst, ',')
		}
		start := len(dst)
		dst = plan.appendLabel(dst, index)
		dst = append(dst, ':')
		if value, ok := item.read(frame); !ok {
			dst = append(dst, "null"...)
		} else if item.key == "" {
			dst = append(dst, item.label...)
		} else {
			dst = strconv.AppendFloat(dst, value, 'g', -1, 64)
		}
		if plan.family != nil && index == plan.family.parameter {
			parameter = span{start, len(dst)}
		}
	}
	return append(dst, '}'), parameter
}

func (plan *Plan) AppendTests(dst []byte, prev, current Frame) []byte {
	dst, _ = plan.appendTests(dst, prev, current)
	return dst
}

func (plan *Plan) appendTests(dst []byte, prev, current Frame) ([]byte, span) {
	var parameter span
	dst = append(dst, '[')
	for index, entry := range plan.nodes {
		if entry.op == "all" || entry.op == "any" {
			continue
		}
		if dst[len(dst)-1] != '[' {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"left":`...)
		left := len(dst)
		dst = plan.appendLabel(dst, entry.left)
		dst = append(dst, `,"op":"`...)
		dst = append(dst, entry.op...)
		dst = append(dst, `","right":`...)
		right := len(dst)
		dst = plan.appendLabel(dst, entry.right)
		if plan.family != nil && index == plan.family.gate {
			start := right
			if entry.left == plan.family.parameter {
				start = left
			}
			parameter = span{start, start + len(plan.labels[plan.family.parameter])}
		}
		dst = append(dst, `,"match":`...)
		match := entry.comparison.matches(plan.operands[entry.left], plan.operands[entry.right], prev, current)
		dst = strconv.AppendBool(dst, match)
		dst = append(dst, '}')
	}
	return append(dst, ']'), parameter
}

type Evidence struct {
	previous, current Frame
	last              *Plan
	columns           [3][]byte
	parameters        [3]span
}

func (proof *Evidence) Reset(previous, current Frame) {
	proof.previous, proof.current, proof.last = previous, current, nil
}

func (proof *Evidence) Frames() (Frame, Frame) {
	return proof.previous, proof.current
}

func (proof *Evidence) Columns(plan *Plan) [3][]byte {
	if proof.last != nil && proof.last.Hash == plan.Hash {
		return proof.columns
	}
	if plan.sameFamily(proof.last) && plan.passesGate(proof.previous, proof.current) && proof.last.passesGate(proof.previous, proof.current) {
		var buffer [64]byte
		label := plan.labels[plan.family.parameter]
		value := append(buffer[:0], label...)
		value = append(value, ':')
		value = append(value, plan.operands[plan.family.parameter].label...)
		var missing [32]byte
		prior := value
		if !proof.previous.Valid {
			prior = append(append(missing[:0], label...), ":null"...)
		}
		for index, next := range [3][]byte{value, prior, label} {
			part := &proof.parameters[index]
			proof.columns[index] = slices.Replace(proof.columns[index], part.start, part.end, next...)
			part.end = part.start + len(next)
		}
	} else {
		proof.columns[0], proof.parameters[0] = plan.appendSnapshot(proof.columns[0][:0], proof.current)
		proof.columns[1], proof.parameters[1] = plan.appendSnapshot(proof.columns[1][:0], proof.previous)
		proof.columns[2], proof.parameters[2] = plan.appendTests(proof.columns[2][:0], proof.previous, proof.current)
	}
	proof.last = plan
	return proof.columns
}
