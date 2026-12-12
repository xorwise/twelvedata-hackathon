package rule

import (
	"crypto/sha256"
	"encoding/binary"
)

type family struct {
	shape     [32]byte
	gate      int
	parameter int
}

func (plan *Plan) classify(gate, parameter int) {
	if len(plan.nodes) < 2 || plan.Rule.Mode != "stream" {
		return
	}
	shape := make([]byte, 0, len(plan.Rule.Condition))
	shape = binary.AppendUvarint(shape, uint64(gate))
	shape = binary.AppendUvarint(shape, uint64(parameter))
	shape = binary.AppendUvarint(shape, uint64(len(plan.nodes)))
	for index, entry := range plan.nodes {
		if index != gate && entry.op != "all" && entry.op != "any" && (entry.left == parameter || entry.right == parameter) {
			return
		}
		shape = append(shape, entry.op...)
		shape = append(shape, 0)
		shape = binary.AppendUvarint(shape, uint64(entry.end))
		shape = binary.AppendUvarint(shape, uint64(entry.left))
		shape = binary.AppendUvarint(shape, uint64(entry.right))
	}
	for index, item := range plan.operands {
		if index != parameter {
			shape = binary.AppendUvarint(shape, uint64(len(item.label)))
			shape = append(shape, item.label...)
		}
	}
	plan.family = &family{shape: sha256.Sum256(shape), gate: gate, parameter: parameter}
}

func (plan *Plan) sameFamily(other *Plan) bool {
	return plan.family != nil && other != nil && other.family != nil && plan.family.shape == other.family.shape
}

func (plan *Plan) passesGate(previous, current Frame) bool {
	gate := plan.nodes[plan.family.gate]
	return gate.comparison.matches(plan.operands[gate.left], plan.operands[gate.right], previous, current)
}

type FrameMatch struct {
	Previous, Current Frame
	last              *Plan
	matched           bool
}

func (frame *FrameMatch) Match(plan *Plan) bool {
	if plan.family == nil {
		return plan.Match(frame.Previous, frame.Current)
	}
	if !plan.passesGate(frame.Previous, frame.Current) {
		return false
	}
	if !plan.sameFamily(frame.last) {
		frame.last = plan
		frame.matched = plan.Match(frame.Previous, frame.Current)
	}
	return frame.matched
}
