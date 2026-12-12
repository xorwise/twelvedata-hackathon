package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	symbol = "EVAL:HOT"
	floor  = 100
	rules  = 100_000
	users  = 1_000
)

type row struct {
	ID, Triggered, Detected, Amount int64
	Owner, RuleID, Symbol           string
	Details                         []byte
}

type phase struct {
	Name      string
	Template  []row
	Snapshots [][]byte
}

type input struct {
	Rules  int
	Owners []string
	Phases []phase
}

func stamp(ordinal int) time.Time {
	return time.UnixMilli(1_700_000_000_000 + int64(ordinal)).UTC()
}

func prepare(path string, ruleCount, userCount, small, spikes int) (data input, err error) {
	data.Rules = ruleCount
	file, err := repository.Open(path, 1)
	if err != nil {
		return data, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	if err := repository.Init(file.DB); err != nil {
		return data, err
	}
	for index := range userCount {
		data.Owners = append(data.Owners, fmt.Sprintf("user-%04d", index))
	}
	if err := stream(file.DB, data.Owners, ruleCount); err != nil {
		return data, err
	}
	var templates [3][]row
	for index, expected := range []int{1, 9, ruleCount} {
		var blocks []row
		rows, err := file.Query(`SELECT `+columns+` FROM alerts WHERE triggered=? ORDER BY id`, stamp(index).UnixNano())
		if err != nil {
			return data, err
		}
		err = readSQL(rows, func(item row) error {
			blocks = append(blocks, item)
			return nil
		})
		if err != nil {
			return data, err
		}
		if total := receipts(blocks); total != int64(expected) {
			return data, fmt.Errorf("stream %d produced %d receipts, want %d", index, total, expected)
		}
		templates[index] = blocks
	}
	data.Phases = []phase{
		{Name: "single", Template: templates[0]},
		{Name: "small", Template: templates[1]},
		{Name: "block", Template: templates[2][:1]},
		{Name: "spike", Template: templates[2]},
	}

	core, err := engine.New(file.DB)
	if err != nil {
		return data, err
	}
	ordinal := 0
	for index := range data.Phases {
		part := &data.Phases[index]
		count := small
		prices := []int{floor, floor + ruleCount}
		switch part.Name {
		case "single":
			prices = []int{floor, floor + 1}
		case "small":
			prices = []int{floor, floor + 1, floor + 1, floor, floor + 8, floor + 8, floor}
		case "spike":
			count = spikes
		}
		for range count {
			ordinal++
			var ticks []engine.Tick
			for _, price := range prices {
				ticks = append(ticks, engine.Tick{Symbol: symbol, Time: stamp(ordinal), Price: float64(price)})
			}
			if err := core.Apply(engine.Eval, ticks); err != nil {
				return data, err
			}
			var body []byte
			if err := file.QueryRow(`SELECT body FROM snapshots WHERE symbol=?`, symbol).Scan(&body); err != nil {
				return data, err
			}
			part.Snapshots = append(part.Snapshots, body)
		}
	}
	return data, nil
}

func stream(db *sql.DB, owners []string, count int) error {
	write, err := repository.Begin(db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	boxes := make([]*repository.Mailbox, len(owners))
	for index, owner := range owners {
		boxes[index] = repository.NewMailbox(owner)
	}
	previous := rule.Frame{Valid: true, Price: floor}
	fire := func(plan *rule.Plan, index, event, width, delay int) error {
		current := rule.Frame{Valid: true, Price: float64(floor + width)}
		triggered := stamp(event)
		detected := triggered.Add(time.Duration(delay) * time.Microsecond)
		return write.Stream(boxes[index%len(boxes)], symbol, triggered, detected, plan, previous, current)
	}
	var first []*rule.Plan
	for index := range count {
		name := fmt.Sprintf("gate-%d", index)
		hash := sha256.Sum256([]byte(name))
		plan, err := rule.Compile(rule.Rule{
			ID: base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(hash[:16]), Name: name,
			Symbols: []string{symbol}, Condition: json.RawMessage(fmt.Sprintf(`{"left":{"price":{}},"op":"gt","right":{"value":%d}}`, floor+index)),
		})
		if err != nil {
			return err
		}
		if index < 8 {
			first = append(first, plan)
		}
		if err := fire(plan, index, 2, count, 1); err != nil {
			return err
		}
	}
	for event := range 2 {
		if err := fire(first[0], 0, event, 1, 1); err != nil {
			return err
		}
	}
	for index, plan := range first {
		if err := fire(plan, index, 1, 8, 2); err != nil {
			return err
		}
	}
	return write.Commit()
}

func receipts(rows []row) int64 {
	var count int64
	for _, item := range rows {
		count += item.Amount
	}
	return count
}

func (data input) replay(visit func(name string, rows []row, snapshot []byte) error) error {
	ordinal := 0
	var sequence int64
	for _, part := range data.Phases {
		for _, snapshot := range part.Snapshots {
			ordinal++
			delta := stamp(ordinal).UnixNano() - part.Template[0].Triggered
			rows := make([]row, len(part.Template))
			for index, item := range part.Template {
				sequence++
				item.ID = sequence
				item.Triggered += delta
				item.Detected += delta
				rows[index] = item
			}
			if err := visit(part.Name, rows, snapshot); err != nil {
				return err
			}
		}
	}
	return nil
}
