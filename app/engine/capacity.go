package engine

import (
	"fmt"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	maxBindings   = 1 << 20
	maxPlanBytes  = 64 << 20
	maxNodes      = 1 << 20
	maxBooks      = 1 << 17
	maxStudySlots = 8 << 20
)

type usage struct {
	bindings, planBytes, nodes    int
	books, groups, studies, slots int
}

func studySlots(spec indicator.Spec) int {
	return max(512, spec.Warmup)
}

func (engine *Engine) admit(plan *rule.Plan) (usage, error) {
	next := engine.used
	next.bindings += len(plan.Rule.Symbols)
	next.planBytes += len(plan.Rule.Condition)
	next.nodes += plan.Size()
	if next.bindings > maxBindings || next.planBytes > maxPlanBytes || next.nodes > maxNodes {
		return usage{}, fmt.Errorf("%w: rule capacity exceeded; reduce the number of symbols or simplify conditions", ErrInvalid)
	}
	if plan.Rule.Mode != "stream" {
		return next, nil
	}
	for _, symbol := range plan.Rule.Symbols {
		index := engine.books[symbol]
		if index == nil {
			next.books++
			if next.books > maxBooks {
				return usage{}, fmt.Errorf("%w: at most %d distinct stream symbols can be active", ErrInvalid, maxBooks)
			}
		}
		if index == nil || index.groups[plan.Hash] == nil {
			next.groups++
		}
		for _, study := range plan.Indicators {
			if index != nil && index.needs[study.Key].refs != 0 {
				continue
			}
			next.studies++
			next.slots += studySlots(study)
			if next.slots > maxStudySlots {
				return usage{}, fmt.Errorf("%w: indicator capacity exceeded (%d study slots); reduce distinct symbols, periods or indicators", ErrInvalid, maxStudySlots)
			}
		}
	}
	return next, nil
}

func (engine *Engine) release(plan *rule.Plan) {
	engine.used.bindings -= len(plan.Rule.Symbols)
	engine.used.planBytes -= len(plan.Rule.Condition)
	engine.used.nodes -= plan.Size()
	if plan.Rule.Mode != "stream" {
		return
	}
	for _, symbol := range plan.Rule.Symbols {
		index := engine.books[symbol]
		if index.groups[plan.Hash].refs == 1 {
			engine.used.groups--
			if len(index.groups) == 1 {
				engine.used.books--
			}
		}
		for _, study := range plan.Indicators {
			if index.needs[study.Key].refs == 1 {
				engine.used.studies--
				engine.used.slots -= studySlots(study)
			}
		}
	}
}
