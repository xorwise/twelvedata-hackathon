package market_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type backtestSource func(context.Context, string, url.Values) ([]byte, error)

func (source backtestSource) Get(ctx context.Context, endpoint string, params url.Values, _ time.Duration) ([]byte, error) {
	return source(ctx, endpoint, params)
}

func backtestPrices(count int) []byte {
	var data strings.Builder
	data.WriteString(`{"values":[`)
	date := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for index := range count {
		if index > 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `{"datetime":%q,"close":%d}`, date.AddDate(0, 0, -index).Format(time.DateOnly), 10+index%2)
	}
	data.WriteString(`]}`)
	return []byte(data.String())
}

func backtestUniverse(test testing.TB, count int, condition string) *rule.Plan {
	test.Helper()
	symbols := make([]string, count)
	for index := range symbols {
		symbols[index] = fmt.Sprintf("LAB%05d", count-index)
	}
	plan, err := rule.Compile(rule.Rule{Name: "Daily value screen", Mode: "daily", Symbols: symbols, Condition: []byte(condition)})
	if err != nil {
		test.Fatal(err)
	}
	return plan
}

func denseBacktest(test testing.TB) (market.History, *rule.Plan) {
	test.Helper()
	plan := backtestUniverse(test, 2048, `{"all":[
		{"left":{"price":{}},"op":"crosses_above","right":{"value":10}},
		{"left":{"field":"statistics.valuations_metrics.trailing_pe"},"op":"lt","right":{"value":13}}]}`)
	prices := backtestPrices(31)
	return market.History{API: backtestSource(func(_ context.Context, endpoint string, _ url.Values) ([]byte, error) {
		if endpoint == "statistics" {
			return []byte(`{"valuations_metrics":{"trailing_pe":"12.25"}}`), nil
		}
		return prices, nil
	})}, plan
}

func TestBacktestFullUniverseDailyCrossings(test *testing.T) {
	history, plan := denseBacktest(test)
	hits, err := history.Backtest(test.Context(), plan, 30)
	if err != nil || len(hits) != 2048*15 {
		test.Fatalf("expected 15 crossings per symbol, got %d hits, %v", len(hits), err)
	}
	for index, hit := range hits {
		if hit.Symbol != plan.Rule.Symbols[2047-index%2048] || hit.Values.Previous["price"] != 10.0 || hit.Values.Current["statistics.valuations_metrics.trailing_pe"] != 12.25 {
			test.Fatalf("wrong symbol order or explanation at %d: %+v", index, hit)
		}
		if index > 0 && index%2048 == 0 && hit.Date <= hits[index-1].Date {
			test.Fatalf("out-of-order dates at hit %d", index)
		}
	}
}

const backtestAboveTen = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`

func wideCondition(comparisons int) string {
	return `{"all":[` + strings.Repeat(backtestAboveTen+`,`, comparisons-1) + backtestAboveTen + `]}`
}

func TestBacktestBudgetsActualHistoryAndFirings(test *testing.T) {
	plan := backtestUniverse(test, 2048, strings.ReplaceAll(wideCondition(64), `"value":10`, `"value":1`))
	prices := backtestPrices(31)
	history := market.History{API: backtestSource(func(context.Context, string, url.Values) ([]byte, error) {
		return prices, nil
	})}
	hits, err := history.Backtest(test.Context(), plan, 4998)
	if err != nil || len(hits) != 2048 {
		test.Fatalf("expected one firing per symbol despite a long requested window, got %d hits, %v", len(hits), err)
	}
}

func TestBacktestBatchesPreserveCrossesAndActiveState(test *testing.T) {
	condition := `{"any":[{"left":{"price":{}},"op":"crosses_above","right":{"value":10}},
		{"left":{"price":{}},"op":"crosses_below","right":{"value":11}},` + wideCondition(256) + `]}`
	plan := dailyPlan(test, condition, "ABC")
	prices := backtestPrices(1001)
	history := market.History{API: backtestSource(func(context.Context, string, url.Values) ([]byte, error) {
		return prices, nil
	})}
	for _, days := range []int{1000, 4998} {
		series, err := history.Daily(test.Context(), plan, "ABC", days)
		if err != nil {
			test.Fatal(err)
		}
		want := engine.Backtest(plan, "ABC", series, days)
		hits, err := history.Backtest(test.Context(), plan, days)
		if err != nil || len(want) != 1 || !reflect.DeepEqual(hits, want) {
			test.Fatalf("days=%d: expected the same uninterrupted firing, got %d hits, %v", days, len(hits), err)
		}
	}
}

func TestBacktestRejectsExcessWorkBeforeEnrichment(test *testing.T) {
	var fields []string
	for index := range 32 {
		fields = append(fields, fmt.Sprintf(`{"left":{"field":"statistics.metric%d"},"op":"gt","right":{"value":0}}`, index))
	}
	prices := backtestPrices(4999)
	for _, check := range []struct{ reason, condition string }{
		{"daily inputs", `{"all":[` + strings.Join(fields, ",") + `]}`},
		{"condition checks", wideCondition(2048)},
	} {
		test.Run(check.reason, func(test *testing.T) {
			plan := dailyPlan(test, check.condition, "ABC")
			history := market.History{API: backtestSource(func(_ context.Context, endpoint string, _ url.Values) ([]byte, error) {
				if endpoint != "time_series" {
					test.Errorf("unexpected enrichment: %s", endpoint)
				}
				return prices, nil
			})}
			hits, err := history.Backtest(test.Context(), plan, 4998)
			if hits != nil || !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), check.reason) {
				test.Fatalf("expected %s error without partial results, got %d hits, %v", check.reason, len(hits), err)
			}
		})
	}
}

func TestBacktestRejectsTooManyActualHitsAndStopsFetching(test *testing.T) {
	plan := backtestUniverse(test, 100, backtestAboveTen)
	prices := backtestPrices(4999)
	var calls atomic.Int32
	history := market.History{API: backtestSource(func(context.Context, string, url.Values) ([]byte, error) {
		calls.Add(1)
		return prices, nil
	})}
	hits, err := history.Backtest(test.Context(), plan, 4998)
	if hits != nil || !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), "alerts") || calls.Load() >= 100 {
		test.Fatalf("expected early alert limit, got %d requests, %d hits, %v", calls.Load(), len(hits), err)
	}
}

func TestBacktestWideHitsCancelInFlightPeer(test *testing.T) {
	plan := dailyPlan(test, wideCondition(512), "ABC", "DEF")
	prices := backtestPrices(2049)
	started := make(chan struct{})
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	history := market.History{API: backtestSource(func(ctx context.Context, _ string, params url.Values) ([]byte, error) {
		if params.Get("symbol") == "ABC" {
			select {
			case <-started:
				return prices, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})}
	hits, err := history.Backtest(ctx, plan, 2048)
	if hits != nil || !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), "response budget") {
		test.Fatalf("expected oversized response to cancel peer without results, got %d hits, %v", len(hits), err)
	}
}

func TestBacktestAdmissionAndCancellation(test *testing.T) {
	plan := backtestUniverse(test, 16, backtestAboveTen)
	started := make(chan struct{}, 32)
	ctx, cancel := context.WithCancelCause(test.Context())
	defer cancel(nil)
	history := market.History{API: backtestSource(func(ctx context.Context, _ string, _ url.Values) ([]byte, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})}
	finished := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := history.Backtest(ctx, plan, 30)
			finished <- err
		}()
	}
	for range 8 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			test.Fatal("workers did not start")
		}
	}
	waiting, stop := context.WithTimeout(test.Context(), 25*time.Millisecond)
	defer stop()
	hits, err := history.Backtest(waiting, plan, 30)
	if hits != nil || !errors.Is(err, context.DeadlineExceeded) || len(started) != 0 {
		test.Fatalf("queued backtest should not fetch: %d extra calls, %v", len(started), err)
	}
	cause := errors.New("client disconnected")
	cancel(cause)
	for range 2 {
		if err := <-finished; !errors.Is(err, cause) {
			test.Fatalf("expected original cancellation cause, got %v", err)
		}
	}
}

func BenchmarkBacktestFullUniverse(bench *testing.B) {
	history, plan := denseBacktest(bench)
	bench.ReportAllocs()
	for bench.Loop() {
		hits, err := history.Backtest(bench.Context(), plan, 30)
		if err != nil || len(hits) != 2048*15 {
			bench.Fatalf("got %d hits, %v", len(hits), err)
		}
		body, err := json.Marshal(hits)
		if err != nil {
			bench.Fatal(err)
		}
		bench.ReportMetric(float64(len(body)), "response-bytes/op")
	}
}
