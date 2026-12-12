package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type soak struct {
	frames, posts int
	want          map[string]*series
}

func evalSymbol(writer int) string { return fmt.Sprintf("EVAL:BENCH%02d", writer) }

func (config settings) newSoak(ctx context.Context, server api, rules [][]binding) (*soak, error) {
	load := &soak{
		frames: int(config.soak * time.Duration(config.rate) / time.Second),
		posts:  int(config.soak * time.Duration(config.evalRate) / time.Second),
	}
	load.want = streamEvents(rules, load.frames+config.tailBurst)
	for writer := range config.writers {
		user, name := config.users+writer, evalSymbol(writer)
		id, err := server.createRule(ctx, user, config.symbols*config.layers+writer, name, "crosses_above", 100)
		if err != nil {
			return nil, fmt.Errorf("writer %d: %w", writer, err)
		}
		if id == "" || load.want[id] != nil {
			return nil, fmt.Errorf("empty or repeated rule ID for writer %d", writer)
		}
		load.want[id] = &series{user: user, symbol: name, nextMS: epochMS + 1, stepMS: 2, price: 110, left: load.posts}
	}
	return load, nil
}

func pace(ctx context.Context, start time.Time, ordinal, rate int) error {
	if rate == 0 {
		return ctx.Err()
	}
	delay := time.Until(start.Add(time.Duration(ordinal) * time.Second / time.Duration(rate)))
	if delay <= 0 {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

type meter struct {
	api
	start       time.Time
	sent, acked atomic.Int64
	peakKiB     int64
}

func (meter *meter) sample(ctx context.Context, phase string, current status) {
	elapsed := time.Since(meter.start)
	sent, acked := meter.sent.Load(), meter.acked.Load()
	rss := currentRSS(ctx, meter.pid)
	meter.peakKiB = max(meter.peakKiB, rss)
	var alertLatency string
	if window := current.AlertDurable; window != nil && window.Count > 0 {
		alertLatency = fmt.Sprintf(" alert_ingress_to_commit_p99_us=%d", window.P99)
	}
	fmt.Printf("sample phase=%s elapsed=%s rss_kib=%s sent=%d received=%d eval_acks=%d committed=%d alerts=%d queue=%d queue_high_water=%d ingress_to_commit_p99_us=%d%s\n",
		phase, elapsed.Round(time.Millisecond), rssValue(rss), sent, current.Stream.Ticks, acked, current.Ticks, current.Alerts, current.Queue, current.High, current.Durable.P99, alertLatency)
}

func (meter *meter) send(ctx context.Context, feed *source, start time.Time, config settings, from, until, rate int) error {
	names := make([]string, config.symbols)
	for index := range names {
		names[index] = symbol(index)
	}
	var buffer []byte
	for position := from; position < until; position++ {
		if (position-from)%config.burst == 0 {
			if err := pace(ctx, start, position-from, rate); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tick := quoteAt(position, config.symbols)
		buffer = tick.encode(buffer[:0], names[tick.index])
		if _, err := feed.write(buffer); err != nil {
			return err
		}
		meter.sent.Add(1)
	}
	return nil
}

func (meter *meter) writeEval(ctx context.Context, start time.Time, writer, posts, rate int) error {
	name := evalSymbol(writer)
	for ordinal := range posts {
		if err := pace(ctx, start, ordinal, rate); err != nil {
			return err
		}
		low := time.UnixMilli(epochMS + int64(2*ordinal)).UTC()
		high := low.Add(time.Millisecond)
		body := fmt.Sprintf(`{"ticks":[{"symbol":%q,"timestamp":%q,"price":90},{"symbol":%q,"timestamp":%q,"price":110}]}`,
			name, low.Format(time.RFC3339Nano), name, high.Format(time.RFC3339Nano))
		var result struct{ Accepted int }
		if err := meter.request(ctx, "/eval/ticks", body, &result); err != nil {
			return fmt.Errorf("%s request %d: %w", name, ordinal, err)
		}
		if result.Accepted != 2 {
			return fmt.Errorf("%s request %d: accepted %d of 2", name, ordinal, result.Accepted)
		}
		meter.acked.Add(1)
	}
	return nil
}

func (load *soak) phase(parent context.Context, meter *meter, feed *source, config settings, tail bool) (status, error) {
	name, from, until, rate, writers := "paced", 0, load.frames, config.rate, config.writers
	if tail {
		name, from, until, rate, writers = "tail", load.frames, load.frames+config.tailBurst, 0, 0
	}
	ctx, cancel := context.WithCancelCause(parent)
	var producers sync.WaitGroup
	defer func() { cancel(nil); producers.Wait() }()
	start := time.Now()
	producers.Go(func() {
		if err := meter.send(ctx, feed, start, config, from, until, rate); err != nil {
			cancel(err)
		}
	})
	for writer := range writers {
		producers.Go(func() {
			if err := meter.writeEval(ctx, start, writer, load.posts, config.evalRate); err != nil {
				cancel(err)
			}
		})
	}
	finished := make(chan time.Time, 1)
	go func() {
		producers.Wait()
		finished <- time.Now()
	}()
	wantPosts := config.writers * load.posts
	wantTicks := until + 2*wantPosts
	sample := time.NewTicker(config.sample)
	defer sample.Stop()
	var lastWrite time.Time
	var poll <-chan time.Time
	var current status
	var drain drainCheck
	for {
		report := false
		select {
		case <-ctx.Done():
			return current, fmt.Errorf("%s after %d received, %d committed: %w", name, current.Stream.Ticks, current.Ticks, context.Cause(ctx))
		case <-sample.C:
			report = true
		case lastWrite = <-finished:
			finished = nil
		case <-poll:
		}
		previous := current
		var err error
		current, err = meter.status(ctx)
		observed := time.Now()
		if err != nil {
			return current, errors.Join(err, context.Cause(ctx))
		}
		if !current.Stream.Connected || current.Stream.Subscribed != config.symbols || current.Rules != len(load.want) ||
			current.Ticks < previous.Ticks || current.Ticks > wantTicks || current.Stream.Ticks < previous.Stream.Ticks || current.Stream.Ticks > until {
			return current, fmt.Errorf("unexpected %s progress: %+v", name, current)
		}
		if !lastWrite.IsZero() {
			ready, err := drain.ready(current, until, wantPosts)
			if err != nil {
				return current, err
			}
			if ready {
				if meter.sent.Load() != int64(until) || meter.acked.Load() != int64(wantPosts) {
					return current, errors.New("incomplete send or EVAL acknowledgement")
				}
				elapsed := observed.Sub(start)
				if tail {
					fmt.Printf("phase=tail unpaced_frames=%d elapsed=%s drain=%s\n", until-from, elapsed, observed.Sub(lastWrite))
				} else {
					fmt.Printf("phase=paced frames=%d eval_posts=%d eval_ticks=%d elapsed=%s drain=%s observed_ws_frames/s=%.0f\n",
						until, wantPosts, 2*wantPosts, elapsed, observed.Sub(lastWrite), float64(until)/elapsed.Seconds())
				}
				current.printLatency()
				meter.sample(ctx, name+"_drained", current)
				return current, context.Cause(ctx)
			}
			poll = time.After(2 * time.Millisecond)
		}
		if report {
			meter.sample(ctx, name, current)
		}
	}
}

func (load *soak) stream(parent context.Context, server api, feed *source, config settings) (status, error) {
	initial, err := server.ready(parent, config)
	if err != nil {
		return initial, err
	}
	meter := &meter{api: server, start: time.Now()}
	meter.sample(parent, "ready", initial)
	ctx, cancel := context.WithCancelCause(parent)
	var readers sync.WaitGroup
	reads := server.startReaders(ctx, cancel, &readers, config)
	current, err := load.phase(ctx, meter, feed, config, false)
	if err == nil && config.tailBurst > 0 {
		current, err = load.phase(ctx, meter, feed, config, true)
	}
	err = errors.Join(err, context.Cause(ctx))
	cancel(nil)
	readers.Wait()
	if err != nil {
		return current, err
	}
	totalReads := 0
	for _, count := range reads {
		totalReads += count
	}
	fmt.Printf("sent=%d received=%d eval_acks=%d committed=%d alerts=%d commits=%d queue_high_water=%d reads=%d sampled_peak_rss_kib=%s\n",
		meter.sent.Load(), current.Stream.Ticks, meter.acked.Load(), current.Ticks, current.Alerts, current.Commits, current.High, totalReads, rssValue(meter.peakKiB))
	return current, nil
}
