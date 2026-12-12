package gateway

import (
	"bytes"
	"container/list"
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxCredits      = 610
	maxConcurrent   = 8
	maxBackground   = 6
	maxPending      = 4096
	foregroundBurst = 3
)

var (
	ErrNotFound = errors.New("market data not found")
	errBusy     = errors.New("market request queue full")
	errStorage  = errors.New("market cache unavailable")
	errLimited  = errors.New("market credit limit reached")
)

type backgroundKey struct{}

func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

type Stats struct {
	Used        int    `json:"used"`
	Limit       int    `json:"limit"`
	CacheHits   uint64 `json:"cache_hits"`
	Requests    uint64 `json:"requests"`
	Coalesced   uint64 `json:"coalesced"`
	Queued      int    `json:"queued"`
	Active      int    `json:"active"`
	Throttled   bool   `json:"throttled"`
	CacheErrors uint64 `json:"cache_errors"`
}

type Client struct {
	db         *sql.DB
	base       string
	apiKey     string
	http       *http.Client
	now        func() time.Time
	cacheBytes atomic.Uint64

	mu         sync.Mutex
	window     budget
	stats      Stats
	flights    map[string]*flight
	foreground list.List
	background list.List
	lowActive  int
	burst      int
	reserving  bool
	wakeup     *time.Timer
}

type flight struct {
	target string
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	users  int
	low    bool
	queued *list.Element
	ttl    time.Duration

	cachedAt time.Time
	body     []byte
	err      error
}

func New(db *sql.DB, baseURL, apiKey string, limit int) (*Client, error) {
	base, err := validateBase(baseURL, apiKey)
	if err != nil || db == nil || limit <= 0 {
		return nil, errors.New("invalid market gateway configuration")
	}
	client := &Client{
		db:      db,
		base:    base,
		apiKey:  apiKey,
		http:    newHTTPClient(),
		now:     time.Now,
		flights: make(map[string]*flight),
		stats:   Stats{Limit: min(limit, maxCredits)},
	}
	if err := client.initStorage(); err != nil {
		return nil, errStorage
	}
	return client, nil
}

func (client *Client) Stats() Stats {
	client.mu.Lock()
	defer client.mu.Unlock()
	stats := client.stats
	stats.Queued = client.foreground.Len() + client.background.Len()
	if client.window.minute >= client.now().Unix()/60 {
		stats.Used = client.window.used
		stats.Throttled = client.window.blocked || stats.Used >= stats.Limit
	}
	return stats
}

func (client *Client) Get(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	target, err := client.target(endpoint, params)
	if err != nil {
		return nil, err
	}
	low, _ := ctx.Value(backgroundKey{}).(bool)
	start := client.now()
	for {
		call, err := client.join(target, low, ttl, start)
		if err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			client.leave(call)
			return nil, ctx.Err()
		case <-call.done:
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !call.cachedAt.IsZero() {
				if ttl <= 0 || call.cachedAt.Before(start.Add(-ttl)) {
					continue
				}
				client.mu.Lock()
				client.stats.CacheHits++
				client.mu.Unlock()
			}
			return bytes.Clone(call.body), call.err
		}
	}
}

func (client *Client) join(target string, low bool, ttl time.Duration, start time.Time) (*flight, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	if call := client.flights[target]; call != nil {
		call.users++
		call.ttl = max(call.ttl, ttl)
		client.stats.Coalesced++
		if call.low && !low {
			call.low = false
			if call.queued != nil {
				client.background.Remove(call.queued)
				call.queued = client.foreground.PushBack(call)
				client.dispatch()
			}
		}
		return call, nil
	}
	if len(client.flights) >= maxPending {
		return nil, errBusy
	}
	ctx, cancel := context.WithCancel(context.Background())
	call := &flight{target: target, ctx: ctx, cancel: cancel, users: 1, low: low, ttl: ttl, done: make(chan struct{})}
	client.flights[target] = call
	if ttl > 0 {
		go client.lookup(call, ttl, start)
	} else {
		client.enqueue(call)
	}
	return call, nil
}

func (client *Client) leave(call *flight) {
	client.mu.Lock()
	defer client.mu.Unlock()
	call.users--
	if call.users == 0 && client.flights[call.target] == call {
		if call.queued != nil {
			client.queue(call.low).Remove(call.queued)
		}
		delete(client.flights, call.target)
		call.cancel()
		client.dispatch()
	}
}

func (client *Client) finish(call *flight, body []byte, err error) {
	if client.flights[call.target] == call {
		delete(client.flights, call.target)
	}
	call.body, call.err = body, err
	call.cancel()
	close(call.done)
}

func (client *Client) queue(low bool) *list.List {
	if low {
		return &client.background
	}
	return &client.foreground
}

func (client *Client) enqueue(call *flight) {
	call.queued = client.queue(call.low).PushBack(call)
	client.dispatch()
}

func (client *Client) dispatch() {
	if client.reserving || client.stats.Active >= maxConcurrent {
		return
	}
	if client.foreground.Len() == 0 && client.background.Len() == 0 {
		if client.wakeup != nil && client.wakeup.Stop() {
			client.wakeup = nil
		}
		return
	}
	low := client.background.Len() > 0 && client.lowActive < maxBackground &&
		(client.foreground.Len() == 0 || client.burst >= foregroundBurst)
	queue := client.queue(low)
	if queue.Len() == 0 {
		return
	}
	now := client.now()
	if client.window.minute >= now.Unix()/60 && (client.window.blocked || client.window.used >= client.stats.Limit) {
		if client.wakeup == nil {
			reset := time.Unix((client.window.minute+1)*60, 0)
			client.wakeup = time.AfterFunc(reset.Sub(now), client.resume)
		}
		return
	}
	call := queue.Remove(queue.Front()).(*flight)
	call.queued = nil
	client.reserving = true
	client.stats.Active++
	if low {
		client.lowActive++
		client.burst = 0
	} else if client.background.Len() > 0 {
		client.burst++
	} else {
		client.burst = 0
	}
	go client.run(call, low)
}

func (client *Client) resume() {
	client.mu.Lock()
	defer client.mu.Unlock()
	client.wakeup = nil
	client.dispatch()
}

func (client *Client) run(call *flight, low bool) {
	var body []byte
	err := client.reserve(call.ctx)
	client.mu.Lock()
	client.reserving = false
	client.dispatch()
	client.mu.Unlock()
	if err == nil {
		body, err = client.fetch(call.ctx, call.target)
		if errors.Is(err, errLimited) {
			client.blockMinute()
		} else if err == nil || errors.Is(err, ErrNotFound) {
			client.store(call, body)
		}
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	client.stats.Active--
	if low {
		client.lowActive--
	}
	if errors.Is(err, errLimited) && call.ctx.Err() == nil {
		client.enqueue(call)
		return
	}
	client.finish(call, body, err)
	client.dispatch()
}
