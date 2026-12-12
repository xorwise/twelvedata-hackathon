package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

type series struct {
	user           int
	symbol         string
	nextMS, stepMS int64
	price, left    int
}

func streamEvents(rules [][]binding, frames int) map[string]*series {
	want := make(map[string]*series)
	span := 3 * len(rules)
	for index, group := range rules {
		visits := 1
		if index < len(rules)/10 {
			visits = 21
		}
		for _, rule := range group {
			firstRound, base := 1+index%16, 110
			if rule.always {
				firstRound, base = 0, 90
			}
			first := firstRound*span + index
			count := 0
			if first < frames {
				count = 1
				if !rule.always {
					count += (frames - first - 1) / (rounds * span)
				}
			}
			ordinal := firstRound * visits
			want[rule.id] = &series{
				user: rule.user, symbol: symbol(index), nextMS: epochMS + int64(ordinal/2),
				stepMS: int64(rounds * visits / 2), price: base + ordinal%5, left: count,
			}
		}
	}
	return want
}

func (load *soak) accept(user int, row alert) error {
	want := load.want[row.Rule]
	if want == nil || want.user != user || row.Symbol != want.symbol || want.left == 0 ||
		!row.Triggered.Equal(time.UnixMilli(want.nextMS)) || row.Values.Price != want.price || row.ID == "" || row.Detected.IsZero() {
		return fmt.Errorf("unexpected alert for user %d: %+v, expected %+v", user, row, want)
	}
	want.left--
	want.nextMS += want.stepMS
	return nil
}

func scanInbox(reader io.Reader, visit func(alert) error) error {
	decoder := json.NewDecoder(reader)
	expect := func(want json.Token) error {
		got, err := decoder.Token()
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("inbox: got %v; want %v", got, want)
		}
		return nil
	}
	for _, token := range []json.Token{json.Delim('{'), "alerts", json.Delim('[')} {
		if err := expect(token); err != nil {
			return err
		}
	}
	var lastID string
	for decoder.More() {
		var row alert
		if err := decoder.Decode(&row); err != nil {
			return err
		}
		if row.ID == "" || row.ID == lastID {
			return fmt.Errorf("empty or repeated adjacent alert ID %q", row.ID)
		}
		lastID = row.ID
		if err := visit(row); err != nil {
			return err
		}
	}
	if err := expect(json.Delim(']')); err != nil {
		return err
	}
	if err := expect(json.Delim('}')); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("inbox: expected end of response")
	}
	return nil
}

func (load *soak) verify(ctx context.Context, server api, users, committed int) error {
	var restored status
	if err := server.request(ctx, "/status", "", &restored); err != nil {
		return err
	}
	if restored.Mode != "offline" || restored.Rules != len(load.want) {
		return fmt.Errorf("unexpected restored state: %+v", restored)
	}
	expected, matched := 0, 0
	for _, events := range load.want {
		expected += events.left
	}
	for user := range users {
		reader, err := server.open(ctx, fmt.Sprintf("/users/%d/alerts", user), "")
		if err != nil {
			return err
		}
		err = scanInbox(reader, func(row alert) error {
			if err := load.accept(user, row); err != nil {
				return err
			}
			matched++
			return nil
		})
		if err := errors.Join(err, reader.Close()); err != nil {
			return fmt.Errorf("user %d: %w", user, err)
		}
	}
	fmt.Printf("after_restart rules=%d expected=%d matched=%d missing=%d committed_alerts=%d\n", restored.Rules, expected, matched, expected-matched, committed)
	if expected != matched || committed != expected {
		return errors.New("alert mismatch")
	}
	return nil
}
