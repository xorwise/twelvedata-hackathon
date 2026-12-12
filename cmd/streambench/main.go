package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type settings struct {
	profile
	cycles, rate, readers int
	probe, soak, sample   time.Duration
	writers, evalRate     int
	tailBurst             int
}

func main() {
	server := flag.String("server", "bin/server", "local server executable")
	name := flag.String("profile", "quick", "quick (10 users/200 rules/20 symbols), peer (200/3600/600) or stress (200/10000/500)")
	var config settings
	flag.IntVar(&config.cycles, "cycles", 2, "crossings per non-constant rule (1-10; not used with -soak)")
	flag.IntVar(&config.rate, "rate", 20000, "target frames/second across bursts; 0 for unpaced outside soak")
	flag.IntVar(&config.burst, "burst", 0, "frames per burst; 0 uses profile default or ~10ms of traffic in soak")
	flag.IntVar(&config.readers, "readers", 2, "concurrent inbox readers (0-16), each polling every 10ms; peer defaults to 0")
	flag.DurationVar(&config.probe, "probe", time.Millisecond, "fixed cycles: /status interval during sends (>=1ms; 0 for drain only, the peer default)")
	flag.DurationVar(&config.soak, "soak", 0, "opt into a paced mixed workload (1s-1h)")
	flag.DurationVar(&config.sample, "sample", time.Second, "soak RSS and queue sampling interval (>=100ms)")
	flag.IntVar(&config.writers, "writers", 2, "soak: concurrent HTTP EVAL writers (0-16)")
	flag.IntVar(&config.evalRate, "eval-rate", 10, "soak: EVAL requests/s per writer (1-1000; two ticks each)")
	flag.IntVar(&config.tailBurst, "tail-burst", 0, "soak: extra unpaced frames after paced traffic drains (0-1000000)")
	timeout := flag.Duration("timeout", 90*time.Second, "whole-run deadline (default adds the soak duration)")
	flag.Parse()
	set := make(map[string]bool)
	flag.Visit(func(option *flag.Flag) { set[option.Name] = true })
	if !set["timeout"] {
		*timeout += config.soak
	}
	if !config.configure(*name, set) || *timeout <= config.soak || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(root, *timeout)
	err := benchmark(ctx, *server, config)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "streambench:", err)
		os.Exit(1)
	}
}

func (config *settings) configure(name string, set map[string]bool) bool {
	size, ok := profiles[name]
	if !ok || config.burst < 0 || config.readers < 0 || config.readers > 16 {
		return false
	}
	if name == "peer" {
		if !set["readers"] {
			config.readers = 0
		}
		if !set["probe"] {
			config.probe = 0
		}
	}
	if config.burst > 0 {
		size.burst = config.burst
	} else if config.soak > 0 {
		size.burst = max(1, config.rate/100)
	}
	config.profile = size
	if config.soak == 0 {
		config.writers = 0
		return config.cycles >= 1 && config.cycles <= 10 && config.rate >= 0 &&
			(config.probe == 0 || config.probe >= time.Millisecond) &&
			!set["writers"] && !set["eval-rate"] && !set["tail-burst"] && !set["sample"]
	}
	return !set["cycles"] && !set["probe"] && config.soak >= time.Second && config.soak <= time.Hour &&
		config.rate >= 1 && config.rate <= 100000 && config.sample >= 100*time.Millisecond &&
		config.writers >= 0 && config.writers <= 16 && config.evalRate >= 1 && config.evalRate <= 1000 &&
		config.tailBurst >= 0 && config.tailBurst <= 1000000
}

type scenario interface {
	stream(context.Context, api, *source, settings) (status, error)
	verify(context.Context, api, int, int) error
}

func benchmark(ctx context.Context, binary string, config settings) error {
	path, err := filepath.Abs(binary)
	if err != nil {
		return err
	}
	directory, err := os.MkdirTemp("", "streambench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	host := instance{path, directory}
	if config.soak == 0 {
		fmt.Printf("users=%d rules=%d symbols=%d cycles=%d rate=%d burst=%d readers=%d probe=%s\n", config.users, config.layers*config.symbols, config.symbols, config.cycles, config.rate, config.burst, config.readers, config.probe)
	} else {
		fmt.Printf("soak=%s stream_users=%d stream_rules=%d symbols=%d rate=%d burst=%d readers=%d writers=%d eval_rate_per_writer=%d tail_burst=%d sample=%s\n", config.soak, config.users, config.layers*config.symbols, config.symbols, config.rate, config.burst, config.readers, config.writers, config.evalRate, config.tailBurst, config.sample)
	}
	var load scenario
	_, err = host.run(ctx, "", func(server api) error {
		rules, err := config.register(ctx, server)
		if err != nil {
			return err
		}
		if config.soak > 0 {
			load, err = config.newSoak(ctx, server, rules)
		} else {
			load = generate(rules, config.cycles)
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("setup: %w", err)
	}
	feed := new(source)
	listener := httptest.NewServer(feed)
	defer listener.Close()
	var committed int
	usage, err := host.run(ctx, "ws"+strings.TrimPrefix(listener.URL, "http"), func(server api) error {
		result, err := load.stream(ctx, server, feed, config)
		committed = result.Alerts
		return err
	})
	if err != nil {
		return fmt.Errorf("stream: %w", err)
	}
	fmt.Printf("stream_process_cpu=%s (includes restore, subscription and shutdown)\n", usage.cpu)
	if config.soak > 0 {
		fmt.Printf("stream_process_peak_rss_kib=%s\n", rssValue(usage.peakKiB))
	}
	_, err = host.run(ctx, "", func(server api) error { return load.verify(ctx, server, config.users+config.writers, committed) })
	return err
}

type distribution struct{ Count, P50, P95, P99, Max int }

func (window distribution) String() string {
	return fmt.Sprintf("last=%d p50=%d p95=%d p99=%d max=%d", window.Count, window.P50, window.P95, window.P99, window.Max)
}

type status struct {
	Mode                                 string
	Rules, Ticks, Alerts, Queue, Commits int
	High                                 int `json:"queue_high_water"`
	Late                                 int `json:"late_live_ticks"`
	Failures                             int `json:"worker_errors"`
	Stream                               struct {
		Connected                               bool
		Subscribed, Ticks, Reconnects, Rejected int
		DialErrors                              int `json:"dial_errors"`
		EmitErrors                              int `json:"emit_errors"`
	}
	Durable      distribution  `json:"ingress_to_commit_us"`
	AlertDurable *distribution `json:"alert_ingress_to_commit_us"`
}

type drainCheck struct{ retry bool }

func (check *drainCheck) ready(current status, frames, evalPosts int) (bool, error) {
	if current.Stream.Ticks != frames || current.Ticks != frames+2*evalPosts || current.Queue != 0 || current.Durable.Count == 0 {
		return false, nil
	}
	want := min(4096, current.Alerts-evalPosts)
	if window := current.AlertDurable; window != nil && window.Count != want {
		if !check.retry {
			check.retry = true
			return false, nil
		}
		return false, fmt.Errorf("alert_ingress_to_commit_us: got %d samples, want %d for %d WebSocket alerts", window.Count, want, current.Alerts-evalPosts)
	}
	return true, nil
}

func (server api) status(ctx context.Context) (status, error) {
	var current status
	if err := server.request(ctx, "/status", "", &current); err != nil {
		return current, err
	}
	stream := current.Stream
	if current.Mode != "fixture" || current.Failures+current.Late+stream.Reconnects+stream.Rejected+stream.DialErrors+stream.EmitErrors != 0 {
		return current, fmt.Errorf("unhealthy stream: %+v", current)
	}
	return current, nil
}

func (load workload) send(ctx context.Context, feed *source, config settings) error {
	start := time.Now()
	for index := range load.frames {
		if config.rate > 0 && index%config.burst == 0 {
			due := start.Add(time.Duration(index) * time.Second / time.Duration(config.rate))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(due)):
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tick := &load.frames[index]
		sent, err := feed.write(tick.wire)
		if err != nil {
			return err
		}
		tick.sent = sent
	}
	return nil
}

func (load workload) observe(ctx context.Context, server api, config settings, finished <-chan struct{}) (status, error) {
	var poll <-chan time.Time
	if config.probe > 0 {
		ticker := time.NewTicker(config.probe)
		defer ticker.Stop()
		poll = ticker.C
	}
	var previous time.Time
	var drain drainCheck
	count := 0
	for {
		select {
		case <-ctx.Done():
			return status{}, fmt.Errorf("after %d committed frames: %w", count, ctx.Err())
		case <-finished:
			finished = nil
		case <-poll:
		}
		started := time.Now()
		current, err := server.status(ctx)
		if err != nil {
			return current, fmt.Errorf("after %d committed frames: %w", count, err)
		}
		observed := time.Now()
		if !current.Stream.Connected || current.Stream.Subscribed != config.symbols || current.Ticks < count || current.Ticks > len(load.frames) || current.Stream.Ticks > len(load.frames) {
			return current, fmt.Errorf("unexpected stream progress: %+v", current)
		}
		for ; count < current.Ticks; count++ {
			load.frames[count].lower = previous
			load.frames[count].upper = observed
		}
		previous = started
		if ready, err := drain.ready(current, len(load.frames), 0); ready || err != nil {
			return current, err
		}
		if finished == nil && (config.probe == 0 || config.probe > 10*time.Millisecond) {
			poll = time.After(10 * time.Millisecond)
		}
	}
}

func (server api) ready(parent context.Context, config settings) (status, error) {
	for {
		current, err := server.status(parent)
		if err != nil {
			return current, err
		}
		if current.Rules != config.layers*config.symbols+config.writers || current.Ticks+current.Alerts != 0 {
			return current, fmt.Errorf("unexpected initial state: %+v", current)
		}
		if current.Stream.Connected && current.Stream.Subscribed == config.symbols {
			return current, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (server api) startReaders(ctx context.Context, cancel context.CancelCauseFunc, tasks *sync.WaitGroup, config settings) []int {
	reads := make([]int, config.readers)
	for reader := range reads {
		tasks.Go(func() {
			poll := time.NewTicker(10 * time.Millisecond)
			defer poll.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-poll.C:
					user := (reader + reads[reader]*config.readers) % config.users
					if err := server.request(ctx, fmt.Sprintf("/users/%d/alerts?limit=8", user), "", &struct{}{}); err != nil {
						cancel(err)
						return
					}
					reads[reader]++
				}
			}
		})
	}
	return reads
}

func (load workload) stream(parent context.Context, server api, feed *source, config settings) (status, error) {
	if initial, err := server.ready(parent, config); err != nil {
		return initial, err
	}
	ctx, cancel := context.WithCancelCause(parent)
	var tasks sync.WaitGroup
	reads := server.startReaders(ctx, cancel, &tasks, config)
	finished := make(chan struct{})
	tasks.Go(func() {
		if err := load.send(ctx, feed, config); err != nil {
			cancel(err)
			return
		}
		close(finished)
	})
	current, err := load.observe(ctx, server, config, finished)
	err = errors.Join(err, context.Cause(ctx))
	cancel(nil)
	tasks.Wait()
	if err != nil {
		return current, err
	}
	totalReads := 0
	for _, count := range reads {
		totalReads += count
	}
	last := load.frames[len(load.frames)-1]
	elapsed := last.upper.Sub(load.frames[0].sent)
	fmt.Printf("sent=%d received=%d committed=%d alerts=%d commits=%d queue_high_water=%d reads=%d\n", len(load.frames), current.Stream.Ticks, current.Ticks, current.Alerts, current.Commits, current.High, totalReads)
	fmt.Printf("elapsed=%s drain=%s ticks/s=%.0f alerts/s=%.0f\n", elapsed, last.upper.Sub(last.sent), float64(current.Ticks)/elapsed.Seconds(), float64(current.Alerts)/elapsed.Seconds())
	current.printLatency()
	return current, nil
}

func (current status) printLatency() {
	fmt.Println("ingress_to_commit_us", current.Durable)
	if current.AlertDurable != nil {
		fmt.Println("alert_ingress_to_commit_us", current.AlertDurable)
	}
}
