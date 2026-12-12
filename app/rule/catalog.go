package rule

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

const (
	maxCatalogEntries   = 128
	minCatalogCondition = 256
	maxCatalogCondition = 8 << 10
	maxCatalogNodes     = 128
	maxCatalogStudies   = 32
	maxCatalogStudy     = 512
	maxCatalogParams    = 16
)

type Compiler struct {
	plans   catalog[conditionKey, *Plan]
	studies catalog[string, indicator.Spec]
}

type conditionKey struct {
	mode, raw  string
	submission bool
}

type catalog[Key comparable, Value any] struct {
	mu      sync.RWMutex
	entries map[Key]Value
}

func (cache *catalog[Key, Value]) get(key Key) (Value, bool) {
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	value, found := cache.entries[key]
	return value, found
}

func (cache *catalog[Key, Value]) put(key Key, value Value) Value {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if current, found := cache.entries[key]; found {
		return current
	}
	if cache.entries == nil {
		cache.entries = make(map[Key]Value)
	} else if len(cache.entries) == maxCatalogEntries {
		clear(cache.entries)
	}
	cache.entries[key] = value
	return value
}

func (compiler *Compiler) Compile(input Rule) (*Plan, error) {
	return compile(input, compiler)
}

func (compiler *Compiler) bind(input Rule) (*Plan, error) {
	template, found := compiler.plans.get(conditionKey{mode: input.Mode, raw: string(input.Condition), submission: input.submission})
	if !found {
		parsed, err := compileCondition(Rule{Mode: input.Mode, Condition: input.Condition, submission: input.submission}, compiler.study)
		if err != nil {
			return nil, err
		}
		template = parsed
		if parsed.cacheable() {
			key := conditionKey{mode: strings.Clone(input.Mode), raw: string(input.Condition), submission: input.submission}
			parsed.Rule.Mode = strings.Clone(parsed.Rule.Mode)
			template = compiler.plans.put(key, parsed)
		}
	}
	plan := *template
	plan.Rule.ID, plan.Rule.Name, plan.Rule.Symbols = input.ID, input.Name, input.Symbols
	plan.Rule.Condition = slices.Clone(template.Rule.Condition)
	plan.Fields = slices.Clone(template.Fields)
	plan.Indicators = slices.Clone(template.Indicators)
	for index := range plan.Indicators {
		plan.Indicators[index].Params = maps.Clone(plan.Indicators[index].Params)
	}
	return &plan, nil
}

func (plan *Plan) cacheable() bool {
	if plan.Size() < 2 || plan.Size() > maxCatalogNodes || len(plan.Rule.Condition) > maxCatalogCondition || len(plan.Indicators) > maxCatalogStudies {
		return false
	}
	for _, spec := range plan.Indicators {
		if !cacheableStudy(spec) {
			return false
		}
	}
	return true
}

func cacheableStudy(spec indicator.Spec) bool {
	return len(spec.Key) <= maxCatalogStudy && len(spec.Params) <= maxCatalogParams
}

func (compiler *Compiler) study(data json.RawMessage) (indicator.Spec, error) {
	if len(data) > maxCatalogStudy {
		return indicator.Parse(data)
	}
	if spec, found := compiler.studies.get(string(data)); found {
		return spec, nil
	}
	spec, err := indicator.Parse(data)
	if err != nil || !cacheableStudy(spec) {
		return spec, err
	}
	return compiler.studies.put(string(data), spec), nil
}
