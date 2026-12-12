package stream

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	batchSize      = 500
	commandSpacing = 700 * time.Millisecond
	ackTimeout     = 15 * time.Second
	retryDelay     = 15 * time.Second
)

type instrument struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
}

func (item *instrument) UnmarshalJSON(data []byte) error {
	if len(data) != 0 && data[0] == '"' {
		return json.Unmarshal(data, &item.Symbol)
	}
	type fields instrument
	return json.Unmarshal(data, (*fields)(item))
}

type subscription struct {
	state            string
	canonical        string
	until            time.Time
	subscribePending bool
}

type subscriptions map[string]subscription

func identity(raw, exchange string) (string, string) {
	symbol := strings.ToUpper(strings.TrimSpace(raw))
	exchange = strings.ToUpper(strings.TrimSpace(exchange))
	if exchange == "PHYSICAL CURRENCY" && strings.Contains(symbol, "/") {
		exchange = ""
	}
	if bare, suffix, qualified := strings.Cut(symbol, ":"); qualified {
		if suffix == "" || exchange != "" && suffix != exchange {
			return "", ""
		}
		return bare, symbol
	}
	if exchange != "" {
		return symbol, symbol + ":" + exchange
	}
	return symbol, symbol
}

func (current subscriptions) next(desired map[string]bool, now time.Time) (string, []string, error) {
	var remove, add, retry []string
	busy := make(map[string]bool)
	qualified := make(map[string]bool)
	healthy := false
	for symbol, entry := range current {
		if desired[symbol] && entry.state == "active" {
			healthy = true
			break
		}
	}
	for symbol, entry := range current {
		bare, _, hasExchange := strings.Cut(symbol, ":")
		if hasExchange {
			qualified[bare] = true
		}
		if entry.state == "subscribe" || entry.state == "unsubscribe" {
			if !now.Before(entry.until) {
				if healthy && entry.state == "subscribe" && desired[symbol] {
					current[symbol] = subscription{state: "rejected", until: now}
					continue
				}
				return "", nil, errors.New("subscription acknowledgement timed out")
			}
			busy[bare] = true
		}
	}
	for symbol, entry := range current {
		if desired[symbol] {
			continue
		}
		bare, _, _ := strings.Cut(symbol, ":")
		switch entry.state {
		case "rejected":
			delete(current, symbol)
		case "subscribe":
			_, hasBare := current[bare]
			if !hasBare || !qualified[bare] {
				remove = append(remove, symbol)
			}
		case "active":
			alias := bare
			if symbol == bare {
				alias = entry.canonical
			}
			other := current[alias]
			if alias != symbol && other.state == "active" && other.canonical == entry.canonical && (desired[alias] || symbol == bare) {
				delete(current, symbol)
			} else if !busy[bare] {
				remove = append(remove, symbol)
			}
		}
	}
	action, symbols := "unsubscribe", remove
	if len(remove) == 0 {
		for symbol := range desired {
			bare, _, _ := strings.Cut(symbol, ":")
			if busy[bare] {
				continue
			}
			entry, exists := current[symbol]
			if !exists {
				add = append(add, symbol)
			} else if entry.state == "rejected" && !now.Before(entry.until) {
				retry = append(retry, symbol)
			}
		}
		if len(add) == 0 {
			add = retry
		}
		action, symbols = "subscribe", add
	}
	slices.Sort(symbols)
	return action, symbols[:min(batchSize, len(symbols))], nil
}

func (entry subscription) expects(unsubscribe bool) bool {
	return entry.state == "unsubscribe" || !unsubscribe && entry.state == "subscribe"
}

type confirmation struct {
	canonical string
	priority  int
	failed    bool
}

func (current subscriptions) confirmations(message event, unsubscribe bool) map[string]confirmation {
	const (
		shared = iota + 1
		unpaired
		exact
	)
	matches := make(map[string]confirmation)
	assign := func(item instrument, failed, split bool) {
		if split != (item.Exchange != "" && !strings.Contains(item.Symbol, ":")) {
			return
		}
		bare, canonical := identity(item.Symbol, item.Exchange)
		if bare == "" {
			return
		}
		qualified, known := current[canonical]
		if qualified.expects(unsubscribe) && matches[canonical].priority != exact {
			matches[canonical] = confirmation{canonical, exact, failed}
			return
		}
		entry := current[bare]
		if bare == canonical || !entry.expects(unsubscribe) || entry.canonical != "" && entry.canonical != canonical {
			return
		}
		if !split && entry.canonical != canonical {
			return
		}
		priority := unpaired
		if known {
			priority = shared
		}
		previous := matches[bare]
		if previous.priority < priority {
			matches[bare] = confirmation{canonical, priority, failed}
		} else if previous.priority == priority && previous.canonical != canonical {
			matches[bare] = confirmation{priority: priority}
		}
	}
	for _, split := range []bool{false, true} {
		for _, item := range message.Success {
			assign(item, false, split)
		}
		for _, item := range message.Fails {
			assign(item, true, split)
		}
	}
	return matches
}

func (current subscriptions) acknowledge(message event, now time.Time) bool {
	unsubscribe := message.Event == "unsubscribe-status"
	if unsubscribe && message.Status == "error" && len(message.Fails) == 0 {
		for _, entry := range current {
			if entry.state == "unsubscribe" {
				return false
			}
		}
		return true
	}
	for symbol, matched := range current.confirmations(message, unsubscribe) {
		if matched.canonical == "" {
			continue
		}
		entry := current[symbol]
		switch entry.state {
		case "unsubscribe":
			if !unsubscribe && entry.subscribePending {
				entry.subscribePending = false
				if !matched.failed {
					entry.canonical = matched.canonical
				}
				current[symbol] = entry
				continue
			}
			if matched.failed {
				return false
			}
			delete(current, symbol)
		case "subscribe":
			if matched.failed {
				current[symbol] = subscription{state: "rejected", until: now.Add(retryDelay)}
			} else {
				current[symbol] = subscription{state: "active", canonical: matched.canonical}
			}
		}
	}
	return true
}

func (client *Client) updateStatsLocked(current subscriptions) bool {
	var active, rejected int
	for _, entry := range current {
		switch entry.state {
		case "active":
			active++
		case "rejected":
			rejected++
		}
	}
	client.stats.Subscribed = active
	client.stats.Rejected = rejected
	return active < len(current)
}

func (client *Client) writeLoop(ctx context.Context, conn *websocket.Conn, current subscriptions, nextCommand *time.Time) {
	heartbeat := time.NewTicker(client.heartbeat)
	defer heartbeat.Stop()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			if write(conn, "heartbeat", nil) != nil {
				return
			}
			continue
		case <-client.changed:
		case <-timer.C:
		}
		client.mu.Lock()
		if delay := time.Until(*nextCommand); delay > 0 {
			client.updateStatsLocked(current)
			client.mu.Unlock()
			timer.Reset(delay)
			continue
		}
		now := time.Now()
		action, symbols, err := current.next(client.desired, now)
		for _, symbol := range symbols {
			entry := current[symbol]
			current[symbol] = subscription{
				state:            action,
				canonical:        entry.canonical,
				until:            now.Add(ackTimeout),
				subscribePending: action == "unsubscribe" && entry.state == "subscribe",
			}
		}
		pending := client.updateStatsLocked(current)
		client.mu.Unlock()
		if err != nil {
			return
		}
		if len(symbols) == 0 {
			if pending {
				timer.Reset(time.Second)
			} else {
				timer.Stop()
			}
			continue
		}
		if write(conn, action, symbols) != nil {
			return
		}
		if earliest := now.Add(-4 * commandSpacing); nextCommand.Before(earliest) {
			*nextCommand = earliest
		}
		*nextCommand = nextCommand.Add(commandSpacing)
		timer.Reset(max(25*time.Millisecond, time.Until(*nextCommand)))
	}
}

func write(conn *websocket.Conn, action string, symbols []string) error {
	if err := conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	message := map[string]any{"action": action}
	if len(symbols) != 0 {
		message["params"] = map[string]string{"symbols": strings.Join(symbols, ",")}
	}
	return conn.WriteJSON(message)
}
