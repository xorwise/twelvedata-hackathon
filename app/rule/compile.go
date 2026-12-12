package rule

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

type Rule struct {
	ID         string          `json:"rule_id,omitempty"`
	Name       string          `json:"name"`
	Symbols    []string        `json:"symbols"`
	Condition  json.RawMessage `json:"condition"`
	Mode       string          `json:"mode,omitempty"`
	submission bool
}

func (input Rule) ForSubmission() Rule {
	input.submission = true
	return input
}

type Plan struct {
	Rule        Rule
	Hash        [32]byte
	DailyInputs [32]byte
	Indicators  []indicator.Spec
	Fields      []string
	UsesPrice   bool
	operands    []operand
	nodes       []node
	gate        PriceGate
	family      *family
	labels      [][]byte
}

type node struct {
	op          string
	comparison  comparison
	left, right int
	end         int
}

type operand struct {
	label    string
	key      string
	constant float64
}

var fieldPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*(\.[a-zA-Z0-9_:-]+)+$`)

func ValidSymbol(symbol string) bool {
	if len(symbol) == 0 || len(symbol) > 96 || symbol == "EVAL:" {
		return false
	}
	for pos := range len(symbol) {
		letter := symbol[pos]
		if letter >= 'A' && letter <= 'Z' || letter >= 'a' && letter <= 'z' || letter >= '0' && letter <= '9' {
			continue
		}
		if strings.IndexByte("^$@", letter) < 0 && (pos == 0 || strings.IndexByte("./:_+~=-", letter) < 0) {
			return false
		}
	}
	return true
}

func IsEval(symbol string) bool { return strings.HasPrefix(symbol, "EVAL:") }

func marketEndpoint(name string) bool {
	switch strings.ToLower(name) {
	case "api_usage", "account", "batch", "batch_requests", "apikey", "api_key", "websocket_usage":
		return false
	}
	return len(name) <= 64
}

func Compile(input Rule) (*Plan, error) {
	return compile(input.ForSubmission(), nil)
}

func compile(input Rule, catalog *Compiler) (*Plan, error) {
	input.Name = strings.TrimSpace(input.Name)
	if input.Name == "" || len(input.Name) > 256 {
		return nil, errors.New("name: provide a non-empty name of at most 256 bytes")
	}
	if len(input.Symbols) == 0 || len(input.Symbols) > 20000 {
		return nil, errors.New("symbols: provide between 1 and 20000 instruments")
	}
	seen := make(map[string]bool, len(input.Symbols))
	unique := make([]string, 0, len(input.Symbols))
	firstEval := -1
	for index, symbol := range input.Symbols {
		if !IsEval(symbol) {
			symbol = strings.ToUpper(symbol)
		}
		if !ValidSymbol(symbol) {
			return nil, fmt.Errorf("symbols[%d]: invalid instrument %q", index, symbol)
		}
		if firstEval < 0 && IsEval(symbol) {
			firstEval = index
		}
		if !seen[symbol] {
			seen[symbol] = true
			unique = append(unique, symbol)
		}
	}
	original := input.Symbols
	input.Symbols = unique
	var plan *Plan
	var err error
	if catalog != nil && len(input.Condition) >= minCatalogCondition && len(input.Condition) <= maxCatalogCondition {
		plan, err = catalog.bind(input)
	} else {
		plan, err = compileCondition(input, indicator.Parse)
	}
	if err != nil {
		return nil, err
	}
	if input.submission && firstEval >= 0 && plan.Rule.Mode != "stream" {
		return nil, fmt.Errorf("symbols[%d]: EVAL: symbols receive ticks only from /eval/ticks and require stream mode; remove %q from this %s rule", firstEval, original[firstEval], plan.Rule.Mode)
	}
	return plan, nil
}

type studyParser func(json.RawMessage) (indicator.Spec, error)

func compileCondition(input Rule, parseStudy studyParser) (*Plan, error) {
	var tree map[string]any
	if err := json.Unmarshal(input.Condition, &tree); err != nil || len(tree) == 0 {
		return nil, errors.New("condition: expected a comparison, all, any or news object")
	}
	canonical, err := json.Marshal(tree)
	if err != nil {
		return nil, err
	}
	input.Condition = canonical
	plan := &Plan{Rule: input, Hash: sha256.Sum256(canonical)}
	plan.Rule.submission = false
	if news, ok := tree["news"]; ok {
		params, object := news.(map[string]any)
		if !object || len(params) != 0 || len(tree) != 1 || (input.Mode != "" && input.Mode != "news") {
			return nil, errors.New(`condition: use {"news":{}} alone for fresh releases`)
		}
		plan.Rule.Mode = "news"
		return plan, nil
	}
	if input.Mode != "" && input.Mode != "daily" && input.Mode != "stream" {
		return nil, errors.New("mode: expected daily or stream")
	}
	compiler := builder{plan: plan, slots: make(map[string]int), parseStudy: parseStudy, submission: input.submission}
	if err := compiler.add(tree); err != nil {
		return nil, fmt.Errorf("condition%s", err)
	}
	if plan.Rule.Mode == "" {
		plan.Rule.Mode = "stream"
	}
	if plan.Rule.Mode == "daily" {
		keys := slices.Clone(plan.Fields)
		for _, study := range plan.Indicators {
			keys = append(keys, study.Key)
		}
		slices.Sort(keys)
		plan.DailyInputs = sha256.Sum256([]byte(strings.Join(keys, "\x00")))
	}
	for index := 0; index < len(plan.nodes); index++ {
		entry := plan.nodes[index]
		if entry.op == "any" {
			index = entry.end - 1
			continue
		}
		if entry.op == "all" {
			continue
		}
		left, right := plan.operands[entry.left], plan.operands[entry.right]
		if left.key == "price" && right.key == "" {
			plan.gate = PriceGate{Level: right.constant, Op: entry.op}
			plan.classify(index, entry.right)
			break
		} else if right.key == "price" && left.key == "" {
			plan.gate = PriceGate{Level: left.constant, Op: entry.op, Reversed: true}
			plan.classify(index, entry.left)
			break
		}
	}
	if _, simple := plan.Gate(); !simple && plan.Rule.Mode == "stream" {
		plan.labels = make([][]byte, len(plan.operands))
		for index, item := range plan.operands {
			label, err := json.Marshal(item.label)
			if err != nil {
				return nil, err
			}
			plan.labels[index] = label
		}
	}
	return plan, nil
}

type builder struct {
	plan       *Plan
	slots      map[string]int
	parseStudy studyParser
	submission bool
}

type comparison struct {
	below, inclusive, crossing bool
}

var comparisons = map[string]comparison{
	"gt": {}, "gte": {inclusive: true},
	"lt": {below: true}, "lte": {below: true, inclusive: true},
	"crosses_above": {crossing: true}, "crosses_below": {below: true, crossing: true},
}

func ValidComparison(op string) bool {
	_, ok := comparisons[op]
	return ok
}

func (build *builder) add(raw any) error {
	start := len(build.plan.nodes)
	if start >= 4096 {
		return errors.New(": exceeds 4096 nodes")
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return errors.New(": expected an object")
	}
	for _, kind := range []string{"all", "any"} {
		if rawList, exists := object[kind]; exists {
			list, ok := rawList.([]any)
			if !ok || len(list) == 0 || len(object) != 1 {
				return fmt.Errorf(".%s: expected one non-empty array and no other keys", kind)
			}
			build.plan.nodes = append(build.plan.nodes, node{op: kind})
			for index, child := range list {
				if err := build.add(child); err != nil {
					return fmt.Errorf(".%s[%d]%w", kind, index, err)
				}
			}
			build.plan.nodes[start].end = len(build.plan.nodes)
			return nil
		}
	}
	op, _ := object["op"].(string)
	if !ValidComparison(op) {
		return fmt.Errorf(".op: unknown operator %q; use gt, gte, lt, lte, crosses_above or crosses_below", op)
	}
	left, err := build.operand(object["left"])
	if err != nil {
		return fmt.Errorf(".left: %w", err)
	}
	right, err := build.operand(object["right"])
	if err != nil {
		return fmt.Errorf(".right: %w", err)
	}
	if len(object) != 3 {
		return errors.New(": a comparison takes only left, op and right")
	}
	build.plan.nodes = append(build.plan.nodes, node{op: op, comparison: comparisons[op], left: left, right: right, end: start + 1})
	return nil
}

func (build *builder) mode(want string) error {
	if mode := build.plan.Rule.Mode; mode != "" && mode != want {
		return errors.New("do not mix daily fields or indicators with streaming intervals")
	}
	build.plan.Rule.Mode = want
	return nil
}

func (build *builder) operand(raw any) (int, error) {
	object, ok := raw.(map[string]any)
	if !ok || len(object) != 1 {
		return 0, errors.New("expected exactly one of price, value, field or indicator")
	}
	var item operand
	for kind, value := range object {
		switch kind {
		case "price":
			if params, ok := value.(map[string]any); !ok || len(params) != 0 {
				return 0, errors.New("price must be an empty object")
			}
			item.label, item.key = "price", "price"
			build.plan.UsesPrice = true
		case "value":
			number, ok := value.(float64)
			if !ok {
				return 0, errors.New("value must be a finite JSON number")
			}
			item.constant = number
			item.label = strconv.FormatFloat(number, 'g', -1, 64)
		case "field":
			path, ok := value.(string)
			if !ok || len(path) > 512 || !fieldPattern.MatchString(path) {
				return 0, errors.New("field must be endpoint.path, for example earnings.earnings.0.surprise_prc")
			}
			endpoint, suffix, _ := strings.Cut(path, ".")
			if !marketEndpoint(endpoint) {
				return 0, errors.New("field must reference a market data endpoint, not account or batch metadata")
			}
			path = strings.ToLower(endpoint) + "." + suffix
			if err := build.mode("daily"); err != nil {
				return 0, err
			}
			item.label, item.key = path, path
			if _, seen := build.slots[path]; !seen {
				build.plan.Fields = append(build.plan.Fields, path)
			}
		case "indicator":
			data, err := json.Marshal(value)
			if err != nil {
				return 0, err
			}
			spec, err := build.parseStudy(data)
			if err != nil {
				return 0, fmt.Errorf("indicator: %w", err)
			}
			if build.submission {
				if err := spec.ValidateSelectors(value.(map[string]any)); err != nil {
					return 0, err
				}
			}
			if !marketEndpoint(spec.Name) {
				return 0, errors.New("indicator must reference a technical indicator endpoint")
			}
			mode := "stream"
			if spec.Interval == "1day" {
				mode = "daily"
			}
			if err := build.mode(mode); err != nil {
				return 0, err
			}
			item.label, item.key = spec.Key, spec.Key
			if _, seen := build.slots[item.label]; !seen {
				build.plan.Indicators = append(build.plan.Indicators, spec)
			}
		default:
			return 0, fmt.Errorf("unknown operand %q; use price, value, field or indicator", kind)
		}
	}
	if index, found := build.slots[item.label]; found {
		return index, nil
	}
	index := len(build.plan.operands)
	build.slots[item.label] = index
	build.plan.operands = append(build.plan.operands, item)
	return index, nil
}
