package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestNewsChunksResumeAfterCheckpointFailure(test *testing.T) {
	for _, check := range []struct{ owners, items int }{{1, newsBatchSize + 1}, {newsBatchSize + 1, 1}, {9, 16}} {
		test.Run(fmt.Sprintf("%dx%d", check.owners, check.items), func(test *testing.T) {
			fixture := newEngineFixture(test)
			subs := make([]*Subscription, check.owners)
			for index := range subs {
				subs[index] = fixture.subscribe(fmt.Sprint(index), `{"news":{}}`, "ABC")
			}
			stamp := time.Now().UTC()
			items := make([]Release, check.items)
			for index := range items {
				items[index] = Release{stamp, rule.News{ID: fmt.Sprint(index), Title: "Results"}}
			}
			publish := func() error { return fixture.ObserveNews("ABC", stamp, items, subs...) }
			verify := func(want int, checkpoint bool) {
				test.Helper()
				var ids, alerts int
				var saved bool
				fixture.must(fixture.db.QueryRow(`SELECT (SELECT count(*) FROM releases), (SELECT count(*) FROM alerts), EXISTS(SELECT 1 FROM news_cursor WHERE symbol='ABC')`).Scan(&ids, &alerts, &saved))
				if ids != want || alerts != want || saved != checkpoint {
					test.Fatalf("expected %d deliveries and checkpoint=%v, got %d IDs, %d alerts, checkpoint=%v", want, checkpoint, ids, alerts, saved)
				}
			}
			fixture.reject("INSERT ON news_cursor", publish)
			verify(newsBatchSize, false)
			if got := fixture.Stats().Alerts; got != newsBatchSize {
				test.Fatalf("counted %d alerts before restart", got)
			}
			fixture.open()
			subs = fixture.Demand().Scheduled
			fixture.must(publish())
			fixture.must(publish())
			verify(check.owners*check.items, true)
			for _, sub := range subs {
				if got := len(fixture.alerts(sub.User)); got != check.items {
					test.Fatalf("owner %s received %d items", sub.User, got)
				}
			}
		})
	}
}

func TestNewsCanceledAndDeletedSubscriptions(test *testing.T) {
	fixture := newEngineFixture(test)
	active := fixture.subscribe("active", `{"news":{}}`, "ABC")
	deleted := fixture.subscribe("deleted", `{"news":{}}`, "ABC")
	items := make([]Release, newsBatchSize+1)
	for index := range items {
		items[index] = Release{deleted.Created, rule.News{ID: fmt.Sprint(index), Title: "Results"}}
	}
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	if err := fixture.ObserveNewsContext(ctx, "ABC", deleted.Created, items, active, deleted); !errors.Is(err, context.Canceled) {
		test.Fatalf("canceled news delivery: %v", err)
	}
	var saved bool
	fixture.must(fixture.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM news_cursor)`).Scan(&saved))
	if saved || fixture.Stats().Alerts != 0 {
		test.Fatal("canceled delivery published progress")
	}
	fixture.must(fixture.Delete(deleted.User, deleted.Plan.Rule.ID))
	fixture.must(fixture.ObserveNews("ABC", deleted.Created, items, active, deleted))
	if len(fixture.alerts(active.User)) != len(items) || len(fixture.alerts(deleted.User)) != 0 {
		test.Fatal("wrong membership across news batches")
	}
}
