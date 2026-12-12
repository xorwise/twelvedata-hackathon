package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	batchSize   = 1000
	pairs       = batchSize / 2
	maxRequests = 8192
)

type workload struct {
	clients, calls, alerts, symbols, hot int
}

func scenarios(list string, total, minimum, alerts, symbols, hot int) ([]workload, error) {
	if total < 1 || total > maxRequests || minimum < 1 || minimum > maxRequests || alerts < 0 || alerts > pairs ||
		hot < 0 || hot > 99 || symbols < 1 || symbols > pairs-pairs*hot/100 {
		return nil, errors.New("invalid workload: check request, alert and symbol bounds (each symbol needs a non-reserved pair)")
	}
	var loads []workload
	seen := make(map[int]bool)
	for _, value := range strings.Split(list, ",") {
		clients, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || clients < 1 || clients > 64 || seen[clients] {
			return nil, fmt.Errorf("expected distinct client counts from 1 to 64, got %q", value)
		}
		seen[clients] = true
		calls := max(minimum, (total+clients-1)/clients)
		if clients*calls > maxRequests || clients*calls*alerts > 2_000_000 {
			return nil, fmt.Errorf("%d clients: limit is %d requests and 2,000,000 alerts per case", clients, maxRequests)
		}
		loads = append(loads, workload{clients, calls, alerts, symbols, hot})
	}
	return loads, nil
}

func main() {
	binary := flag.String("server", "bin/server", "local Latch executable")
	clients := flag.String("clients", "1,8,16", "comma-separated concurrent client counts (1-64)")
	total := flag.Int("total", 1000, "target requests per case, rounded up to equal shares")
	minimum := flag.Int("min", 200, "minimum requests per client")
	alerts := flag.Int("alerts", 1, "threshold crossings per 1000-tick batch (0-500)")
	symbols := flag.Int("symbols", 1, "distinct EVAL symbols per client (1-500)")
	hot := flag.Int("hot", 0, "percent of tick pairs reserved for the first symbol (0-99)")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall deadline including setup and recovery")
	flag.Parse()
	loads, err := scenarios(*clients, *total, *minimum, *alerts, *symbols, *hot)
	if err != nil || flag.NArg() != 0 || *timeout <= 0 {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		flag.Usage()
		os.Exit(2)
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(root, *timeout)
	path, err := filepath.Abs(*binary)
	if err == nil {
		for _, load := range loads {
			if err = load.run(ctx, path); err != nil {
				break
			}
		}
	}
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "evalbench:", err)
		os.Exit(1)
	}
}

func (load workload) run(ctx context.Context, binary string) error {
	directory, err := os.MkdirTemp("", "evalbench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	host := instance{binary, directory}
	fmt.Printf("clients=%d calls/client=%d ticks/batch=%d alerts/batch=%d symbols/client=%d hot_reserved_pct=%d\n",
		load.clients, load.calls, batchSize, load.alerts, load.symbols, load.hot)
	rules := make([]string, load.clients)
	var result measurement
	var prior []receipt
	err = host.run(ctx, true, func(server api) error {
		if err := server.check(0, 0, 0, 0); err != nil {
			return err
		}
		var err error
		result, err = load.measure(server, rules)
		if err != nil {
			return err
		}
		if err := server.check(load.clients, load.clients*load.symbols, len(result.samples), load.alerts); err != nil {
			return err
		}
		prior, err = load.verify(server, rules, nil)
		return err
	})
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	fmt.Printf("clients=%d before_kill=%d signal=SIGKILL\n", load.clients, len(prior))
	err = host.run(ctx, false, func(server api) error {
		if err := server.check(load.clients, load.clients*load.symbols, 0, 0); err != nil {
			return err
		}
		_, err := load.verify(server, rules, prior)
		return err
	})
	if err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	fmt.Printf("clients=%d after_restart=%d unique_stable_receipts=%d\n", load.clients, len(prior), len(prior))
	result.report(load.clients)
	return nil
}
