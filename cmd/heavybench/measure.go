package main

import (
	"errors"
	"fmt"
	"net/http/httptrace"
	"slices"
	"sync"
	"time"
)

type samples []time.Duration

func (values samples) percentile(rank int) int64 {
	return values[(len(values)*rank-1)/100].Microseconds()
}

func (values samples) report(name string) {
	if len(values) == 0 {
		return
	}
	slices.Sort(values)
	fmt.Printf("phase=%s requests=%d request_us p50=%d p95=%d p99=%d max=%d\n", name, len(values),
		values.percentile(50), values.percentile(95), values.percentile(99), values.percentile(100))
}

func register(server api, rules []subscription) error {
	seen := make(map[string]bool, len(rules))
	var conditionBytes, bodyBytes int
	started := time.Now()
	for index, rule := range rules {
		body := encode(rule)
		conditionBytes += len(rule.Condition)
		bodyBytes += len(body)
		var result struct {
			ID string `json:"rule_id"`
		}
		if err := server.request(fmt.Sprintf("/users/%d/rules", rule.owner), body, 201, &result); err != nil {
			return fmt.Errorf("rule %d: %w", index, err)
		}
		if result.ID == "" || seen[result.ID] {
			return fmt.Errorf("rule %d: missing or duplicate ID", index)
		}
		seen[result.ID], rules[index].ID = true, result.ID
	}
	elapsed := time.Since(started)
	fmt.Printf("registered=%d elapsed=%s rules/s=%.1f condition_bytes=%d rule_post_bytes=%d\n",
		len(rules), elapsed, float64(len(rules))/elapsed.Seconds(), conditionBytes, bodyBytes)
	return nil
}

type measurement struct {
	heavy, small          samples
	elapsed               time.Duration
	overlaps, commits     int
	commitTime            time.Duration
	heavyBytes, sideBytes int
}

func (load workload) measure(server api, timed []tick, before status) (measurement, error) {
	result := measurement{heavy: make(samples, load.requests), small: make(samples, load.requests*load.sidecars)}
	side := make([]api, load.sidecars)
	for client := range side {
		side[client] = newAPI(server.ctx, server.base)
		defer side[client].client.CloseIdleConnections()
		if err := side[client].request("/healthz", nil, 200, &struct{}{}); err != nil {
			return result, err
		}
	}
	batches, small := make([][]byte, load.requests), make([][]byte, len(result.small))
	for wave := range batches {
		batches[wave] = payload(timed[wave*load.batch : (wave+1)*load.batch])
		result.heavyBytes += len(batches[wave])
		for client := range side {
			index := wave*load.sidecars + client
			small[index] = payload(sideTicks(client, wave))
			result.sideBytes += len(small[index])
		}
	}
	started := time.Now()
	for wave, body := range batches {
		flushed := make(chan struct{})
		release := sync.OnceFunc(func() { close(flushed) })
		heavy := server
		heavy.ctx = httptrace.WithClientTrace(server.ctx, &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { release() }})
		starts := make([]time.Time, len(side))
		failures := make([]error, len(side))
		var workers sync.WaitGroup
		for client, endpoint := range side {
			workers.Go(func() {
				index := wave*load.sidecars + client
				<-flushed
				starts[client] = time.Now()
				failures[client] = endpoint.ticks(small[index], 2)
				result.small[index] = time.Since(starts[client])
			})
		}
		sent := time.Now()
		err := heavy.ticks(body, load.batch)
		ended := time.Now()
		result.heavy[wave] = ended.Sub(sent)
		release()
		workers.Wait()
		if err != nil {
			return result, fmt.Errorf("heavy wave %d: %w", wave, err)
		}
		if err := errors.Join(failures...); err != nil {
			return result, fmt.Errorf("sidecar wave %d: %w", wave, err)
		}
		for _, start := range starts {
			if start.Before(ended) {
				result.overlaps++
			}
		}
	}
	result.elapsed = time.Since(started)
	ticks := before.Ticks + len(timed) + 2*len(small)
	after, err := server.check(load, ticks, load.rules*load.fanouts+len(small), before.Commits+load.requests, before.Commits+load.requests+len(small))
	result.commits = after.Commits - before.Commits
	result.commitTime = time.Duration(after.CommitNS - before.CommitNS)
	return result, err
}

func (load workload) report(result measurement) {
	var plain, mass, sidePlain, sideMass samples
	for wave, sample := range result.heavy {
		others := result.small[wave*load.sidecars : (wave+1)*load.sidecars]
		if load.fanout(wave) {
			mass = append(mass, sample)
			sideMass = append(sideMass, others...)
		} else {
			plain = append(plain, sample)
			sidePlain = append(sidePlain, others...)
		}
	}
	result.heavy.report("heavy")
	plain.report("heavy_plain")
	mass.report("heavy_fanout")
	result.small.report("sidecar")
	sidePlain.report("sidecar_plain")
	sideMass.report("sidecar_fanout")
	requests := load.requests + len(result.small)
	ticks := load.batch*load.requests + 2*len(result.small)
	alerts := load.rules*load.fanouts + len(result.small)
	rate := func(count int) float64 { return float64(count) / result.elapsed.Seconds() }
	fmt.Printf("elapsed=%s requests=%d ticks=%d alerts=%d commits=%d commit_time=%s sidecar_overlaps=%d heavy_post_bytes=%d sidecar_post_bytes=%d\n",
		result.elapsed, requests, ticks, alerts, result.commits, result.commitTime, result.overlaps, result.heavyBytes, result.sideBytes)
	fmt.Printf("requests/s=%.1f heavy_requests/s=%.1f sidecar_requests/s=%.1f ticks/s=%.1f alerts/s=%.1f\n",
		rate(requests), rate(load.requests), rate(len(result.small)), rate(ticks), rate(alerts))
}
