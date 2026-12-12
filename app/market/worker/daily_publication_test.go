package worker

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
)

const (
	publicationCross = `{"left":{"indicator":{"name":"sma","interval":"1day"}},"op":"crosses_above","right":{"value":10}}`
	priorPrice       = `{"values":[{"datetime":"2026-12-11","close":9}]}`
	bothPrices       = `{"values":[{"datetime":"2026-12-12","close":12},{"datetime":"2026-12-11","close":9}]}`
	priorStudy       = `{"values":[{"datetime":"2026-12-11","sma":9}]}`
)

type publicationFeed struct {
	now                      time.Time
	prices, confirmed, study string
	reads                    int
}

func (feed *publicationFeed) Get(_ context.Context, endpoint string, params url.Values, _ time.Duration) ([]byte, error) {
	feed.reads++
	switch endpoint {
	case "time_series":
		if strings.HasSuffix(params.Get("end_date"), "T23:59:59") {
			return []byte(feed.confirmed), nil
		}
		return []byte(feed.prices), nil
	case "exchange_schedule":
		return []byte(`{"data":[{"code":"XNYS","sessions":[{"close_time":"16:00:00"}]}]}`), nil
	case "sma":
		if feed.study == "" {
			return nil, gateway.ErrNotFound
		}
		return []byte(feed.study), nil
	case "statistics":
		return []byte(`{}`), nil
	default:
		return nil, fmt.Errorf("unexpected endpoint %s", endpoint)
	}
}

func (feed *publicationFeed) schedule(test *testing.T) *schedule {
	core := newCore(test, openFile(test, "publication.db"))
	history := market.History{API: feed, Now: func() time.Time { return feed.now }}
	return newSchedule(core, history, new(atomic.Uint64))
}

func (feed *publicationFeed) poll(test *testing.T, jobs *schedule, now, next time.Time) {
	test.Helper()
	feed.now = now
	jobs.refresh(jobs.core.Demand(), now)
	if len(jobs.pending) != 1 || jobs.deferred != 0 {
		test.Fatalf("expected one daily input group at %s, got %d pending, %d deferred", now, len(jobs.pending), jobs.deferred)
	}
	entry := jobs.pending[0]
	jobs.dispatched(entry)
	jobs.refresh(jobs.core.Demand(), now)
	if len(jobs.pending) != 0 {
		test.Fatal("duplicate active daily job")
	}
	entry.err = jobs.process(test.Context(), entry)
	jobs.complete(entry, now)
	if entry.err != nil || jobs.stats.Load() != 0 || !jobs.progress[entry.key].next.Equal(next) {
		test.Fatalf("at %s: expected next poll at %s, got %+v, %v", now, next, jobs.progress[entry.key], entry.err)
	}
	jobs.refresh(jobs.core.Demand(), next.Add(-time.Nanosecond))
	if len(jobs.pending) != 0 {
		test.Fatal("daily group retried before its deadline")
	}
}

func TestDailyPublicationRecoversPriceThenIndicatorOnce(test *testing.T) {
	feed := publicationFeed{prices: priorPrice, study: priorStudy}
	jobs := feed.schedule(test)
	create(test, jobs.core, "cross", publicationCross, "BTC/USD")
	create(test, jobs.core, "level", `{"any":[`+publicationCross+`,{"left":{"price":{}},"op":"gt","right":{"value":8}}]}`, "BTC/USD")
	start := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	feed.poll(test, jobs, start, start.Add(time.Minute))
	feed.prices = bothPrices
	feed.study = `{"values":[{"datetime":"2026-12-12","sma":null},{"datetime":"2026-12-11","sma":9}]}`
	feed.poll(test, jobs, start.Add(time.Minute), start.Add(3*time.Minute))
	if jobs.core.Stats().Alerts != 1 {
		test.Fatal("an absent study must not fire a crossing or suppress the independent branch")
	}
	feed.study = `{"values":[{"datetime":"2026-12-12","sma":11},{"datetime":"2026-12-11","sma":9}]}`
	feed.poll(test, jobs, start.Add(3*time.Minute), start.Add(30*time.Minute))
	if jobs.core.Stats().Alerts != 2 {
		test.Fatal("cross did not recover before the regular half-hour poll")
	}
	feed.poll(test, jobs, start.Add(30*time.Minute), start.Add(time.Hour))
	if feed.reads != 8 || jobs.core.Stats().Alerts != 2 {
		test.Fatalf("expected two shared reads per poll without duplicate triggers, got %d reads and %d alerts", feed.reads, jobs.core.Stats().Alerts)
	}
	for owner, date := range map[string]string{"level": "2026-12-11", "cross": "2026-12-12"} {
		var dates []string
		err := jobs.core.Inbox(test.Context(), owner, time.Time{}, 10, func(alert repository.Alert) error {
			dates = append(dates, alert.Triggered.Format(time.DateOnly))
			return nil
		})
		if err != nil || len(dates) != 1 || dates[0] != date {
			test.Fatalf("%s: expected a single %s alert, got %v, %v", owner, date, dates, err)
		}
	}
}

func TestDailyPublicationStopsOnFirstCompleteRead(test *testing.T) {
	feed := publicationFeed{prices: bothPrices, study: priorStudy}
	jobs := feed.schedule(test)
	create(test, jobs.core, "desk", publicationCross, "BTC/USD")
	start := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	feed.poll(test, jobs, start, start.Add(time.Minute))
	feed.study = `{"values":[{"datetime":"2026-12-12","sma":0},{"datetime":"2026-12-11","sma":9}]}`
	feed.poll(test, jobs, start.Add(time.Minute), start.Add(30*time.Minute))
}

func TestDailyPublicationBudgetSurvivesRefreshAndNewDemand(test *testing.T) {
	feed := publicationFeed{prices: bothPrices, study: priorStudy}
	jobs := feed.schedule(test)
	create(test, jobs.core, "first", publicationCross, "BTC/USD")
	boundary := time.Date(2026, 12, 13, 0, 30, 0, 0, time.UTC)
	feed.poll(test, jobs, boundary.Add(-15*time.Second), boundary)
	feed.poll(test, jobs, boundary, boundary.Add(time.Minute))
	create(test, jobs.core, "second", publicationCross, "BTC/USD")
	feed.poll(test, jobs, boundary.Add(15*time.Second), boundary.Add(time.Minute))
	feed.poll(test, jobs, boundary.Add(time.Minute), boundary.Add(3*time.Minute))
	feed.poll(test, jobs, boundary.Add(3*time.Minute), boundary.Add(30*time.Minute))
	feed.poll(test, jobs, boundary.Add(30*time.Minute), boundary.Add(time.Hour))
	feed.poll(test, jobs, boundary.Add(time.Hour), boundary.Add(90*time.Minute))
	if feed.reads != 14 || jobs.core.Stats().Alerts != 0 {
		test.Fatalf("unexpected extra work or triggers: %d reads, %d alerts", feed.reads, jobs.core.Stats().Alerts)
	}
	tomorrow := boundary.AddDate(0, 0, 1)
	feed.poll(test, jobs, tomorrow, tomorrow.Add(time.Minute))
}

func TestDailyPublicationRequiresEvidence(test *testing.T) {
	const exchange = `{"meta":{"mic_code":"XNYS","exchange_timezone":"America/New_York"},"values":[{"datetime":"2026-12-11","close":11},{"datetime":"2026-12-10","close":10}]}`
	const older = `{"values":[{"datetime":"2026-12-10","close":10}]}`
	weekend := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	closeTime := time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC)
	for _, check := range []struct {
		name, symbol, prices, confirmed, study string
		now                                    time.Time
		retry                                  bool
	}{
		{"confirmed exchange close", "ABC", exchange, older, "", closeTime, true},
		{"unconfirmed stock date", "ABC", priorPrice, "", "", weekend, false},
		{"forex Saturday after Friday", "EUR/USD", `{"meta":{"type":"Physical Currency"},"values":[{"datetime":"2026-12-11","close":9}]}`, "", "", weekend, true},
		{"forex Sunday after Friday", "EUR/USD", `{"meta":{"type":"Physical Currency"},"values":[{"datetime":"2026-12-11","close":9}]}`, "", "", weekend.AddDate(0, 0, 1), true},
		{"forex Sunday after Saturday", "EUR/USD", `{"meta":{"type":"Forex"},"values":[{"datetime":"2026-12-12","close":9}]}`, "", "", weekend.AddDate(0, 0, 1), true},
		{"forex Monday after Sunday", "EUR/USD", `{"meta":{"type":"Forex"},"values":[{"datetime":"2026-12-13","close":9}]}`, "", "", weekend.AddDate(0, 0, 2), true},
		{"forex Monday after Friday", "EUR/USD", `{"meta":{"type":"Forex"},"values":[{"datetime":"2026-12-11","close":9}]}`, "", "", weekend.AddDate(0, 0, 2), true},
		{"stale forex archive", "EUR/USD", `{"meta":{"type":"Forex"},"values":[{"datetime":"2026-12-10","close":9}]}`, "", "", weekend.AddDate(0, 0, 2), false},
		{"stale continuous archive", "BTC/USD", older, "", "", weekend, false},
		{"absent endpoint", "BTC/USD", bothPrices, "", "", weekend, false},
		{"no study history", "BTC/USD", bothPrices, "", `{"values":[{"datetime":"2026-12-12","sma":null}]}`, weekend, false},
		{"sparse historical study", "BTC/USD", bothPrices, "", `{"values":[{"datetime":"2026-12-12","sma":0},{"datetime":"2026-12-11","sma":null}]}`, weekend, false},
	} {
		test.Run(check.name, func(test *testing.T) {
			feed := publicationFeed{prices: check.prices, confirmed: check.confirmed, study: check.study}
			jobs := feed.schedule(test)
			create(test, jobs.core, "desk", `{"all":[`+publicationCross+`,{"left":{"field":"statistics.missing"},"op":"gt","right":{"value":0}}]}`, check.symbol)
			delay := 30 * time.Minute
			if check.retry {
				delay = time.Minute
			}
			feed.poll(test, jobs, check.now, check.now.Add(delay))
			if check.retry {
				feed.poll(test, jobs, check.now.Add(time.Minute), check.now.Add(3*time.Minute))
				feed.poll(test, jobs, check.now.Add(3*time.Minute), check.now.Add(30*time.Minute))
			}
		})
	}
}
