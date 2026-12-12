package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type reply struct {
	body []byte
	err  error
}

func asyncGet(ctx context.Context, client *Client, endpoint string, ttl time.Duration) <-chan reply {
	result := make(chan reply, 1)
	go func() {
		body, err := client.Get(ctx, endpoint, nil, ttl)
		result <- reply{body, err}
	}()
	return result
}

func receive[Value any](test *testing.T, events <-chan Value) Value {
	test.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(5 * time.Second):
		test.Fatal("timed out waiting for event")
		var zero Value
		return zero
	}
}

func waitStats(test *testing.T, client *Client, ready func(Stats) bool) {
	test.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ready(client.Stats()) {
		if time.Now().After(deadline) {
			test.Fatalf("unexpected gateway state: %+v", client.Stats())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCoalescingAndCancellation(test *testing.T) {
	entered := make(chan struct{}, 10)
	release := make(chan struct{})
	stopped := make(chan struct{}, 10)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		entered <- struct{}{}
		select {
		case <-req.Context().Done():
			stopped <- struct{}{}
		case <-release:
			_, _ = io.WriteString(writer, `{"ok":true}`)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	client := testClient(test, openDB(test, ":memory:"), server.URL, 610)
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first := asyncGet(Background(firstCtx), client, "earnings", 0)
	receive(test, entered)
	followers := make([]<-chan reply, 32)
	for index := range followers {
		followers[index] = asyncGet(ctx, client, "earnings", time.Hour)
	}
	waitStats(test, client, func(stats Stats) bool { return stats.Coalesced == uint64(len(followers)) })
	cancelFirst()
	if result := receive(test, first); !errors.Is(result.err, context.Canceled) {
		test.Fatalf("first waiter: %v", result.err)
	}
	lastCtx, cancelLast := context.WithCancel(ctx)
	last := asyncGet(lastCtx, client, "news", 0)
	receive(test, entered)
	cancelLast()
	if result := receive(test, last); !errors.Is(result.err, context.Canceled) {
		test.Fatalf("last waiter: %v", result.err)
	}
	receive(test, stopped)
	close(release)
	for _, follower := range followers {
		result := receive(test, follower)
		if result.err != nil || string(result.body) != `{"ok":true}` {
			test.Fatalf("shared request was canceled or mutated: %v", result.err)
		}
		result.body[0] = '!'
	}
	if _, err := client.Get(ctx, "earnings", nil, time.Hour); err != nil {
		test.Fatal(err)
	}
	if stats := client.Stats(); stats.Used != 2 || stats.Requests != 2 || stats.CacheHits != 1 {
		test.Fatalf("wrong coalesced counters: %+v", stats)
	}
	if _, err := client.Get(lastCtx, "news", nil, time.Hour); !errors.Is(err, context.Canceled) {
		test.Fatalf("pre-canceled request: %v", err)
	}
}

func TestRateLimitBlocksAllEndpointsAcrossRestart(test *testing.T) {
	for _, kind := range []string{"http", "json"} {
		test.Run(kind, func(test *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
				if calls.Add(1) == 1 {
					if kind == "http" {
						writer.WriteHeader(http.StatusTooManyRequests)
						_, _ = io.WriteString(writer, "private")
					} else {
						_, _ = io.WriteString(writer, `{"code":"429","status":"error","message":"private"}`)
					}
					return
				}
				_, _ = io.WriteString(writer, `{"ok":true}`)
			}))
			defer server.Close()
			database := openDB(test, ":memory:")
			client := testClient(test, database, server.URL, 610)
			ctx, cancel := context.WithCancel(test.Context())
			defer cancel()
			var elapsed atomic.Int64
			client.now = func() time.Time { return testMinute.Add(time.Duration(elapsed.Load())) }
			first := asyncGet(ctx, client, "quote", time.Hour)
			waiting := func(stats Stats) bool { return stats.Queued == 1 && stats.Throttled && stats.Active == 0 }
			waitStats(test, client, waiting)
			restarted := testClient(test, database, server.URL, 610)
			if stats := restarted.Stats(); stats.Used != 1 || !stats.Throttled {
				test.Fatalf("missing persistent cooldown: %+v", stats)
			}
			otherCtx, cancelOther := context.WithCancel(ctx)
			other := asyncGet(otherCtx, restarted, "earnings", time.Hour)
			waitStats(test, restarted, waiting)
			cancelOther()
			if result := receive(test, other); !errors.Is(result.err, context.Canceled) || calls.Load() != 1 {
				test.Fatalf("retry during cooldown: %v, %d calls", result.err, calls.Load())
			}
			elapsed.Store(int64(time.Minute))
			client.mu.Lock()
			client.dispatch()
			client.mu.Unlock()
			if result := receive(test, first); result.err != nil || string(result.body) != `{"ok":true}` {
				test.Fatalf("retry failed: %v", result.err)
			}
			if stats := client.Stats(); stats.Used != 1 || stats.Requests != 2 || stats.Throttled || calls.Load() != 2 {
				test.Fatalf("wrong counters after retry: %+v", stats)
			}
		})
	}
}

func TestMinuteRolloverAndPriority(test *testing.T) {
	requests := make(chan string, 5)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		requests <- req.URL.Path
		_, _ = io.WriteString(writer, `{}`)
	}))
	defer server.Close()
	database := openDB(test, ":memory:")
	first := testClient(test, database, server.URL, 1)
	if _, err := first.Get(test.Context(), "quote", nil, time.Hour); err != nil {
		test.Fatal(err)
	}
	receive(test, requests)
	client := testClient(test, database, server.URL, 1)
	start := time.Now()
	client.now = func() time.Time { return testMinute.Add(59*time.Second + time.Since(start)) }
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	background := asyncGet(Background(ctx), client, "news", 0)
	waitStats(test, client, func(stats Stats) bool { return stats.Queued == 1 })
	promoted := asyncGet(Background(ctx), client, "earnings", 0)
	waitStats(test, client, func(stats Stats) bool { return stats.Queued == 2 })
	foreground := asyncGet(ctx, client, "earnings", 0)
	waitStats(test, client, func(stats Stats) bool { return stats.Coalesced == 1 })
	if _, err := client.Get(ctx, "quote", nil, time.Hour); err != nil || client.Stats().CacheHits != 1 {
		test.Fatalf("cache unavailable while throttled: %v", err)
	}
	if path := receive(test, requests); path != "/earnings" || time.Since(start) < time.Second {
		test.Fatalf("wrong first dispatch at rollover: %s after %s", path, time.Since(start))
	}
	if receive(test, promoted).err != nil || receive(test, foreground).err != nil {
		test.Fatal("promoted request failed")
	}
	cancel()
	if result := receive(test, background); !errors.Is(result.err, context.Canceled) {
		test.Fatalf("queued cancellation: %v", result.err)
	}
	if stats := client.Stats(); stats.Queued != 0 || stats.Used != 1 || stats.Requests != 1 {
		test.Fatalf("unexpected dispatches: %+v", stats)
	}
}

func TestBoundedConcurrencyReservesForegroundCapacity(test *testing.T) {
	entered := make(chan string, 20)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		entered <- req.URL.Path
		<-req.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	client := testClient(test, openDB(test, ":memory:"), server.URL, 610)
	var results []<-chan reply
	for index := range maxConcurrent {
		results = append(results, asyncGet(Background(ctx), client, fmt.Sprintf("bg%d", index), 0))
	}
	for range maxBackground {
		receive(test, entered)
	}
	for index := range maxConcurrent - maxBackground {
		endpoint := fmt.Sprintf("fg%d", index)
		results = append(results, asyncGet(ctx, client, endpoint, 0))
		if path := receive(test, entered); path != "/"+endpoint {
			test.Fatalf("background occupied a reserved slot: %s", path)
		}
	}
	results = append(results, asyncGet(ctx, client, "overflow", 0))
	waitStats(test, client, func(stats Stats) bool {
		return stats.Active == maxConcurrent && stats.Queued == len(results)-maxConcurrent
	})
	cancel()
	for _, result := range results {
		if !errors.Is(receive(test, result).err, context.Canceled) {
			test.Fatal("canceled caller did not exit")
		}
	}
	waitStats(test, client, func(stats Stats) bool { return stats.Active == 0 && stats.Queued == 0 })
}

func TestBackgroundMakesProgressWithForegroundBacklog(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		_, _ = io.WriteString(writer, `{}`)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	client := testClient(test, openDB(test, ":memory:"), server.URL, foregroundBurst+1)
	client.mu.Lock()
	client.reserving = true
	client.mu.Unlock()
	background := asyncGet(Background(ctx), client, "news", 0)
	var foreground []<-chan reply
	for index := range 12 {
		foreground = append(foreground, asyncGet(ctx, client, fmt.Sprintf("fg%d", index), 0))
	}
	waitStats(test, client, func(stats Stats) bool { return stats.Queued == len(foreground)+1 })
	client.mu.Lock()
	client.reserving = false
	client.dispatch()
	client.mu.Unlock()
	if result := receive(test, background); result.err != nil {
		test.Fatal(result.err)
	}
	waitStats(test, client, func(stats Stats) bool { return stats.Active == 0 && stats.Throttled })
	if got := client.Stats().Queued; got != len(foreground)-foregroundBurst {
		test.Fatalf("incorrect number still waiting: %d", got)
	}
	cancel()
	for _, pending := range foreground {
		receive(test, pending)
	}
}

func TestBudgetIsAtomicAndFailsClosed(test *testing.T) {
	const limit = 7
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(writer, `{}`)
	}))
	defer server.Close()
	path := filepath.Join(test.TempDir(), "market.db")
	first := testClient(test, openDB(test, path), server.URL, limit)
	second := testClient(test, openDB(test, path), server.URL, limit)
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	const perClient = 12
	results := make(chan error, perClient*2)
	for index := range perClient {
		for _, client := range []*Client{first, second} {
			go func() {
				_, err := client.Get(ctx, fmt.Sprintf("data%d", index), nil, 0)
				results <- err
			}()
		}
	}
	for range limit {
		if err := receive(test, results); err != nil {
			test.Fatal(err)
		}
	}
	for _, client := range []*Client{first, second} {
		waitStats(test, client, func(stats Stats) bool {
			return stats.Throttled && stats.Active == 0 && stats.Queued+int(stats.Requests) == perClient
		})
	}
	cancel()
	for range perClient*2 - limit {
		if err := receive(test, results); !errors.Is(err, context.Canceled) {
			test.Fatalf("expected cancellation for excess request, got %v", err)
		}
	}
	if calls.Load() != limit {
		test.Fatalf("expected %d total credits, got %d requests", limit, calls.Load())
	}
	database := openDB(test, ":memory:")
	closed := testClient(test, database, server.URL, 610)
	if err := database.Close(); err != nil {
		test.Fatal(err)
	}
	if _, err := closed.Get(test.Context(), "quote", nil, 0); !errors.Is(err, errStorage) || calls.Load() != limit {
		test.Fatalf("unmetered request on storage failure: %v", err)
	}
}
