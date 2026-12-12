package controller

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
)

func TestEvalStrictTickFieldsAndChunkedInput(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	public.create(test, evalRule)
	const stamp = `"timestamp":"2026-01-02T00:00:00.123456789Z"`
	const prefix = `{"ticks":[{"symbol":"EVAL:A","price":105,` + stamp + `},`
	for _, entry := range []string{
		`{"symbol":"EVAL:A","price":99,"price":100,` + stamp + `}`,
		`{"symbol":"EVAL:A","price":99,"pr\u0069ce":100,` + stamp + `}`,
		`{"symbol":"EVAL:A","Price":99,` + stamp + `}`,
		`{"symbol":"EVAL:A","price":99,` + stamp + `,"other":null}`,
		`{"symbol":"EVAL:A","price":"99",` + stamp + `}`,
		`{"symbol":"EVAL:A","price":99}`,
		`{"symbol":"EVAL:A",` + stamp + `}`,
		`{"price":99,` + stamp + `}`,
		`{"symbol":"EVAL:A","price":99,"timestamp":null}`,
		`{"symbol":"EVAL:A","price":99,"timestamp":"2026-01-02T00:00:00.1234567891Z"}`,
		`{"symbol":"EVAL:A","price":99,"timestamp":"2026-01-02T01:00:00.12345678901+01:00"}`,
		`{"symbol":"EVAL:A","price":99,"` + strings.Repeat("x", 4096) + `":true}`,
	} {
		reason := public.do(test, "POST", "/eval/ticks", prefix+entry+`]}`, 400)
		if !strings.Contains(reason, "ticks[1]") || len(reason) > 1024 {
			test.Fatalf("expected bounded, local field diagnostic: %.250s", reason)
		}
	}
	if stats := api.Engine.Stats(); stats.Ticks != 0 || stats.Commits != 0 || stats.Alerts != 0 {
		test.Fatalf("invalid suffix applied the first tick: %+v", stats)
	}
	const body = prefix + `{"timestamp":"2026-01-02T01:00:00.123456789000+01:00","pr\u0069ce":99,"symbol":"EVAL:\u0041"}]}`
	request := httptest.NewRequest("POST", "/eval/ticks", strings.NewReader(body))
	request.ContentLength = -1
	response := httptest.NewRecorder()
	public.handler.ServeHTTP(response, request)
	if response.Code != 200 || response.Body.String() != `{"accepted":2}` || api.Engine.Stats().Alerts != 1 {
		test.Fatalf("unknown-length JSON with equal instants: %d %s", response.Code, response.Body)
	}
	public.do(test, "GET", alertsPath+"?since=2026-01-02T00:00:00.1234567891Z", "", 400)
	public.do(test, "GET", alertsPath+"?since=2026-01-02T00:00:00.1234567890Z", "", 200)
}

func TestEvalGroupIsolation(test *testing.T) {
	api, file := testAPI(test)
	public := client{handler: api.Router()}
	public.create(test, evalRule)
	writer := evalWriter{core: api.Engine}
	makeCall := func(symbol string, second int64, price float64) *evalCall {
		return &evalCall{ctx: test.Context(), ticks: []engine.Tick{{Symbol: symbol, Time: time.Unix(second, 0).UTC(), Price: price}}}
	}
	first, other, cancelled := makeCall("EVAL:A", 100, 110), makeCall("EVAL:B", 100, 120), makeCall("EVAL:A", 110, 10)
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	cancelled.ctx = ctx
	writer.commit([]*evalCall{first, cancelled, other})
	if stats := api.Engine.Stats(); stats.Commits != 1 || stats.Alerts != 2 || stats.Ticks != 2 || first.err != nil || other.err != nil || !errors.Is(cancelled.err, context.Canceled) {
		test.Fatalf("expected one commit excluding cancelled caller: %+v", stats)
	}
	before, invalid, after := makeCall("EVAL:A", 101, 90), makeCall("EVAL:B", 101, 80), makeCall("EVAL:A", 101, 105)
	invalid.ticks = append(invalid.ticks, makeCall("EVAL:A", 99, 50).ticks...)
	writer.commit([]*evalCall{before, invalid, after})
	if before.err != nil || after.err != nil || !errors.Is(invalid.err, engine.ErrInvalid) || !strings.Contains(invalid.err.Error(), "ticks[1]") {
		test.Fatalf("expected isolated local error index: %v, %v, %v", before.err, invalid.err, after.err)
	}
	if stats := api.Engine.Stats(); stats.Commits != 3 || stats.Alerts != 3 || stats.Ticks != 4 {
		test.Fatalf("invalid sibling advanced state: %+v", stats)
	}
	if _, err := file.Exec(`CREATE TRIGGER reject_update BEFORE UPDATE ON snapshots BEGIN SELECT RAISE(ABORT,'disk error'); END`); err != nil {
		test.Fatal(err)
	}
	left, right := makeCall("EVAL:B", 102, 80), makeCall("EVAL:B", 103, 101)
	writer.commit([]*evalCall{left, right})
	if left.err == nil || right.err == nil || api.Engine.Stats().Ticks != 4 {
		test.Fatalf("failed commit leaked success: %v %v", left.err, right.err)
	}
}

func TestEvalGroupConcurrentSubmit(test *testing.T) {
	api, _ := testAPI(test)
	writer := evalWriter{core: api.Engine}
	prior := &evalGroup{done: make(chan struct{}), sealed: true}
	writer.tail = prior
	done := make(chan error, 6)
	for range cap(done) {
		go func() {
			batch := []engine.Tick{{Symbol: "EVAL:A", Time: time.Unix(100, 0).UTC(), Price: 3}}
			done <- writer.submit(test.Context(), batch)
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		writer.mu.Lock()
		ready := writer.tail != nil && writer.tail.size == cap(done)
		writer.mu.Unlock()
		if ready || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(prior.done)
	for range cap(done) {
		if err := <-done; err != nil {
			test.Fatal(err)
		}
	}
	if stats := api.Engine.Stats(); stats.Commits != 1 || stats.Ticks != uint64(cap(done)) {
		test.Fatalf("did not share one durable commit: %+v", stats)
	}
}

func TestEvalWriterOrdersFullGroups(test *testing.T) {
	api, _ := testAPI(test)
	prior := &evalGroup{done: make(chan struct{}), sealed: true}
	writer := evalWriter{core: api.Engine, tail: prior}
	results := make(chan error, 4)
	last := prior
	for index := range cap(results) {
		ticks := make([]engine.Tick, mergeLimit/2+1)
		for pos := range ticks {
			ticks[pos] = engine.Tick{Symbol: "EVAL:ORDER", Time: time.Unix(int64(index+1), 0).UTC(), Price: 1}
		}
		go func() { results <- writer.submit(test.Context(), ticks) }()
		deadline := time.Now().Add(2 * time.Second)
		for {
			writer.mu.Lock()
			tail := writer.tail
			writer.mu.Unlock()
			if tail != last {
				last = tail
				break
			}
			if time.Now().After(deadline) {
				close(prior.done)
				test.Fatal("writer failed to enqueue the next group")
			}
			time.Sleep(time.Millisecond)
		}
	}
	close(prior.done)
	for range cap(results) {
		if err := <-results; err != nil {
			test.Fatalf("a later group overtook an earlier one: %v", err)
		}
	}
	if stats := api.Engine.Stats(); stats.Commits != uint64(cap(results)) {
		test.Fatal(stats)
	}
}

func TestCommitPanicCannotAcknowledgeFollowers(test *testing.T) {
	writer := evalWriter{}
	prior := &evalGroup{done: make(chan struct{}), sealed: true}
	writer.tail = prior
	interrupted := make(chan bool, 1)
	go func() {
		defer func() { interrupted <- recover() != nil }()
		_ = writer.submit(test.Context(), []engine.Tick{{Symbol: "EVAL:FAIL", Time: time.Unix(1, 0), Price: 1}})
	}()
	deadline := time.Now().Add(2 * time.Second)
	var follower *evalCall
	for {
		writer.mu.Lock()
		if writer.tail != prior {
			follower = &evalCall{ctx: test.Context(), ticks: writer.tail.calls[0].ticks, err: errIncompleteCommit}
			writer.tail.calls = append(writer.tail.calls, follower)
		}
		writer.mu.Unlock()
		if follower != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(prior.done)
	if !<-interrupted || follower == nil || follower.err == nil || writer.tail != nil {
		test.Fatal("aborted group acknowledged a follower or wedged the writer")
	}
}

func BenchmarkReadTicks(bench *testing.B) {
	const tick = `{"symbol":"EVAL:FUTURE01","price":123.45,"timestamp":"2026-12-12T10:01:02.345Z"}`
	body := `{"ticks":[` + strings.Repeat(tick+",", 999) + tick + `]}`
	bench.SetBytes(int64(len(body)))
	bench.ReportAllocs()
	for bench.Loop() {
		ticks, err := readTicks(strings.NewReader(body), int64(len(body)))
		if err != nil || len(ticks) != 1000 {
			bench.Fatalf("expected 1000 parsed ticks, got %d: %v", len(ticks), err)
		}
	}
}
