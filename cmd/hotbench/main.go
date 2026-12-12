package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const symbol = "EVAL:HOT"
const floor = 100

type workload struct {
	users, rules, spikes, batch, fanouts int
	descending                           bool
}

func main() {
	var load workload
	binary := flag.String("server", "bin/server", "local Latch executable")
	flag.IntVar(&load.users, "users", 10, "number of users (1 to rules)")
	flag.IntVar(&load.rules, "rules", 1000, "total distinct thresholds (3-100000)")
	flag.IntVar(&load.spikes, "spikes", 100, "small-movement requests (1-10000)")
	flag.IntVar(&load.batch, "batch", 128, "ticks per small-movement request (6-4096)")
	flag.IntVar(&load.fanouts, "fanouts", 1, "single-tick mass fanout requests (1-32)")
	flag.BoolVar(&load.descending, "descending", false, "register thresholds in descending order")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall deadline including setup and recovery")
	flag.Parse()
	if flag.NArg() != 0 || load.users < 1 || load.users > load.rules || load.rules < 3 || load.rules > 100000 ||
		load.spikes < 1 || load.spikes > 10000 || load.batch < 6 || load.batch > 4096 ||
		load.fanouts < 1 || load.fanouts > 32 || *timeout <= 0 {
		flag.Usage()
		os.Exit(2)
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(root, *timeout)
	err := load.run(ctx, *binary)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "hotbench:", err)
		os.Exit(1)
	}
}

func (load workload) run(ctx context.Context, binary string) error {
	path, err := filepath.Abs(binary)
	if err != nil {
		return err
	}
	directory, err := os.MkdirTemp("", "hotbench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	host := instance{path, filepath.Join(directory, "hot.sqlite")}
	fmt.Printf("symbol=%s users=%d rules=%d spikes=%d batch=%d", symbol, load.users, load.rules, load.spikes, load.batch)
	if load.fanouts > 1 {
		fmt.Printf(" fanouts=%d", load.fanouts)
	}
	if load.descending {
		fmt.Print(" order=descending")
	}
	fmt.Println()
	ids := make([]string, load.rules)
	prior := make([]receipts, load.users)
	err = host.run(ctx, 0, func(server api) error {
		if err := load.register(server, ids); err != nil {
			return err
		}
		if err := load.move(server); err != nil {
			return err
		}
		if err := host.storage("spikes"); err != nil {
			return err
		}
		if err := load.fanout(server); err != nil {
			return err
		}
		if err := host.storage("fanout"); err != nil {
			return err
		}
		return load.verify(server, ids, prior, false)
	})
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	if err := host.storage("after_kill"); err != nil {
		return err
	}
	err = host.run(ctx, load.rules, func(server api) error {
		if err := load.checkRules(server, ids); err != nil {
			return err
		}
		if err := load.holdRearm(server); err != nil {
			return err
		}
		return load.verify(server, ids, prior, true)
	})
	if err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	return host.storage("clean_exit")
}

func (load workload) register(server api, ids []string) error {
	seen := make(map[string]bool, load.rules)
	stats := phase{start: time.Now()}
	for position := range ids {
		index := position
		if load.descending {
			index = load.rules - 1 - position
		}
		body := fmt.Sprintf(`{"name":"gate-%d","symbols":[%q],"condition":{"left":{"price":{}},"op":"gt","right":{"value":%d}}}`, index, symbol, floor+index)
		var result struct {
			ID string `json:"rule_id"`
		}
		if err := server.request(fmt.Sprintf("/users/%d/rules", index%load.users), body, 201, &result, &stats); err != nil {
			return fmt.Errorf("rule %d: %w", index, err)
		}
		if result.ID == "" || seen[result.ID] {
			return fmt.Errorf("empty or duplicate rule ID at threshold %d", floor+index)
		}
		seen[result.ID], ids[index] = true, result.ID
	}
	stats.report("create", 0, 0)
	return server.check(load.rules, 0, 0, 0)
}

func stamp(ordinal int) time.Time {
	return time.UnixMilli(1_700_000_000_000 + int64(ordinal)).UTC()
}

func (server api) ticks(ordinal, status int, stats *phase, prices ...int) error {
	var body strings.Builder
	date := stamp(ordinal).Format(time.RFC3339Nano)
	body.WriteString(`{"ticks":[`)
	for index, price := range prices {
		if index > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `{"symbol":%q,"timestamp":%q,"price":%d}`, symbol, date, price)
	}
	body.WriteString(`]}`)
	var result struct{ Accepted int }
	if err := server.request("/eval/ticks", body.String(), status, &result, stats); err != nil {
		return err
	}
	if status == 200 && result.Accepted != len(prices) {
		return fmt.Errorf("batch %d: accepted %d of %d ticks", ordinal, result.Accepted, len(prices))
	}
	return nil
}

func (load workload) width() int { return min(8, load.rules-1) }

func (load workload) prices() []int {
	prices := make([]int, load.batch)
	copy(prices, []int{floor + 1, floor + 1, floor, floor + load.width(), floor + load.width(), floor})
	for index := 6; index < len(prices); index++ {
		prices[index] = floor - index%2
	}
	return prices
}

func (load workload) move(server api) error {
	stats := phase{start: time.Now()}
	if err := server.ticks(0, 200, &stats, floor); err != nil {
		return err
	}
	stats.report("seed", 1, 0)
	prices := load.prices()
	stats = phase{start: time.Now()}
	for batch := range load.spikes {
		if err := server.ticks(batch+1, 200, &stats, prices...); err != nil {
			return err
		}
	}
	ticks, alerts := load.spikes*load.batch, load.spikes*(1+load.width())
	stats.report("spikes", ticks, alerts)
	return server.check(load.rules, ticks+1, alerts, load.spikes+1)
}

func (load workload) highOrdinal(index int) int { return load.spikes + 1 + 2*index }

func (load workload) alerts() int { return load.spikes*(1+load.width()) + load.rules*load.fanouts }

func (load workload) fanout(server api) error {
	stats := phase{start: time.Now()}
	for index := range load.fanouts {
		ordinal := load.highOrdinal(index)
		if index > 0 {
			if err := server.ticks(ordinal-1, 200, nil, floor); err != nil {
				return fmt.Errorf("rearm before fanout %d: %w", index+1, err)
			}
		}
		if err := server.ticks(ordinal, 200, &stats, floor+load.rules); err != nil {
			return fmt.Errorf("fanout %d: %w", index+1, err)
		}
	}
	if load.fanouts == 1 {
		stats.report("fanout", 1, load.rules)
	} else {
		fmt.Print(fanoutReport(stats.samples, load.rules))
	}
	return server.check(load.rules, load.spikes*load.batch+2*load.fanouts, load.alerts(), load.spikes+2*load.fanouts)
}

func (load workload) holdRearm(server api) error {
	last := load.highOrdinal(load.fanouts - 1)
	high := floor + load.rules
	if err := server.ticks(last-1, 400, nil, floor); err != nil {
		return err
	}
	stats := phase{start: time.Now()}
	if err := server.ticks(last, 200, &stats, high); err != nil {
		return err
	}
	if err := server.ticks(last+1, 200, &stats, high-1, high); err != nil {
		return err
	}
	stats.report("hold_rearm", 3, 1)
	return server.check(load.rules, 3, 1, 2)
}
