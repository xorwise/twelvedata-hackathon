package worker

import (
	"slices"
	"sync"
	"time"
)

type distribution struct {
	Count  int   `json:"count"`
	Median int64 `json:"p50"`
	P95    int64 `json:"p95"`
	P99    int64 `json:"p99"`
	Max    int64 `json:"max"`
}

type latency struct {
	mu      sync.Mutex
	next    int
	count   int
	samples [4096]int64
}

func (window *latency) record(duration time.Duration) {
	window.recordN(duration, 1)
}

func (window *latency) recordN(duration time.Duration, weight int) {
	if weight <= 0 {
		return
	}
	weight = min(weight, len(window.samples))
	value := duration.Microseconds()
	window.mu.Lock()
	defer window.mu.Unlock()
	for range weight {
		window.samples[window.next] = value
		window.next = (window.next + 1) % len(window.samples)
	}
	window.count = min(window.count+weight, len(window.samples))
}

func (window *latency) stats() distribution {
	window.mu.Lock()
	samples := slices.Clone(window.samples[:window.count])
	window.mu.Unlock()
	count := len(samples)
	if count == 0 {
		return distribution{}
	}
	slices.Sort(samples)
	return distribution{count, samples[(count*50-1)/100], samples[(count*95-1)/100], samples[(count*99-1)/100], samples[count-1]}
}
