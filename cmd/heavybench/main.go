package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"
)

func main() {
	var load workload
	binary := flag.String("server", "bin/server", "local Latch executable")
	flag.IntVar(&load.users, "users", 200, "users (1 to rules)")
	flag.IntVar(&load.rules, "rules", 1000, "total compound rules (1-10000)")
	flag.IntVar(&load.plans, "plans", 0, "distinct compound conditions (0 = one per rule)")
	flag.IntVar(&load.requests, "requests", 128, "timed heavy requests (1-4096)")
	flag.IntVar(&load.batch, "batch", 4, "ticks per heavy request (3-128)")
	flag.IntVar(&load.fanouts, "fanouts", 4, "mass firings (0-64, at most one per request)")
	flag.IntVar(&load.sidecars, "sidecars", 2, "concurrent two-tick requests per wave (0-16)")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall deadline including setup and recovery")
	flag.Parse()
	if load.plans == 0 {
		load.plans = load.rules
	}
	if flag.NArg() != 0 || !load.valid() || *timeout <= 0 {
		fmt.Fprintln(os.Stderr, "limits: 131072 heavy ticks, 100000 heavy alerts, 2000 possible heavy alerts per user including probe")
		flag.Usage()
		os.Exit(2)
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(root, *timeout)
	err := load.run(ctx, *binary)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "heavybench:", err)
		os.Exit(1)
	}
}

func (load workload) run(ctx context.Context, binary string) error {
	path, err := filepath.Abs(binary)
	if err != nil {
		return err
	}
	directory, err := os.MkdirTemp("", "heavybench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	host := instance{path, filepath.Join(directory, "heavy.sqlite")}
	fmt.Printf("symbol=%s users=%d heavy_rules=%d plans=%d nodes/rule=%d comparisons/rule=%d studies=18 requests=%d batch=%d fanouts=%d sidecars=%d\n",
		hot, load.users, load.rules, load.plans, nodes, comparisons, load.requests, load.batch, load.fanouts, load.sidecars)
	warm, timed, probe := load.market()
	hits := rises(slices.Concat(warm, timed, probe))
	if len(hits) != load.fanouts+1 {
		return fmt.Errorf("oracle found %d rises including probe", len(hits))
	}
	rules := load.subscriptions()
	var result measurement
	var prior receipts
	err = host.run(ctx, workload{}, func(server api) error {
		if err := register(server, rules); err != nil {
			return err
		}
		started := time.Now()
		for chunk := range slices.Chunk(warm, warmBatch) {
			if err := server.ticks(payload(chunk), len(chunk)); err != nil {
				return fmt.Errorf("warmup: %w", err)
			}
		}
		calls := (len(warm) + warmBatch - 1) / warmBatch
		before, err := server.check(load, len(warm), 0, calls, calls)
		if err != nil {
			return err
		}
		fmt.Printf("warm_ticks=%d elapsed=%s groups=%d indicators=%d\n", before.Ticks, time.Since(started), before.Groups, before.Indicators)
		if err := host.storage("warm"); err != nil {
			return err
		}
		result, err = load.measure(server, timed, before)
		if err != nil {
			return err
		}
		if err := host.storage("load"); err != nil {
			return err
		}
		prior, err = verify(server, load.events(rules, hits[:load.fanouts]), nil)
		return err
	})
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	err = host.run(ctx, load, func(server api) error {
		if err := checkRules(server, load.users, rules); err != nil {
			return err
		}
		if err := server.ticks(payload(probe), len(probe)); err != nil {
			return err
		}
		if _, err := server.check(load, len(probe), 1+(load.rules-1)/load.plans, 1, 1); err != nil {
			return err
		}
		_, err := verify(server, load.events(rules, hits), prior)
		return err
	})
	if err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	if err := host.storage("clean_exit"); err != nil {
		return err
	}
	load.report(result)
	return nil
}
