package worker

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/market"
)

type newsArchive struct {
	latest         time.Time
	spacing        time.Duration
	count          int
	calls          int
	repeat         bool
	omitPagination bool
}

func (archive *newsArchive) Get(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) ([]byte, error) {
	archive.calls++
	if endpoint != "press_releases" || params.Get("symbol") != "NEWS" || params.Get("outputsize") != "10" || ttl != 45*time.Second {
		return nil, fmt.Errorf("unexpected request: %s %v", endpoint, params)
	}
	const layout = "2006-01-02T15:04:05"
	since, err := time.Parse(layout, params.Get("start_date"))
	if err != nil {
		return nil, err
	}
	through, err := time.Parse(layout, params.Get("end_date"))
	if err != nil {
		return nil, err
	}
	page, err := strconv.Atoi(params.Get("page"))
	if err != nil {
		return nil, err
	}
	skip := (page - 1) * 10
	if archive.repeat {
		skip = 0
	}
	var rows []string
	for index := range archive.count {
		stamp := archive.latest.Add(-time.Duration(index) * archive.spacing)
		if stamp.After(through) || stamp.Before(since) {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		rows = append(rows, fmt.Sprintf(`{"id":%d,"datetime":%q,"title":"Report"}`, index, stamp.Format(time.DateTime)))
		if len(rows) == 10 {
			break
		}
	}
	if archive.omitPagination {
		return fmt.Appendf(nil, `{"press_releases":[%s]}`, strings.Join(rows, ",")), ctx.Err()
	}
	return fmt.Appendf(nil, `{"pagination":{"current_page":%d,"per_page":10},"press_releases":[%s]}`, page, strings.Join(rows, ",")), ctx.Err()
}

func newsFile(test *testing.T, earliest time.Time) *repository.File {
	test.Helper()
	file := openFile(test, "news.db")
	create(test, newCore(test, file), "reader", `{"news":{}}`, "NEWS")
	if _, err := file.Exec(`UPDATE rules SET created=?`, earliest.UnixNano()); err != nil {
		test.Fatal(err)
	}
	return file
}

func (archive *newsArchive) poll(test *testing.T, file *repository.File, scheduled time.Time) (time.Time, int, error) {
	test.Helper()
	archive.calls = 0
	core := newCore(test, file)
	jobs := newSchedule(core, market.History{API: archive}, new(atomic.Uint64))
	jobs.refresh(core.Demand(), scheduled)
	entry := jobs.pending[0]
	pollErr := jobs.process(test.Context(), entry)
	cursor, err := core.NewsCursor("NEWS", entry.since)
	if err != nil {
		test.Fatal(err)
	}
	var alerts, ids int
	if err := file.QueryRow(`SELECT (SELECT count(*) FROM alerts), (SELECT count(*) FROM releases)`).Scan(&alerts, &ids); err != nil || ids != alerts {
		test.Fatalf("%d IDs, %d alerts, %v", ids, alerts, err)
	}
	test.Logf("%d requests, %d durable alerts, covered through %s, error %v", archive.calls, alerts, cursor.Through, pollErr)
	return cursor.Through, alerts, pollErr
}

func TestNewsRepeatedPageDoesNotCheckpoint(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	earliest := now.Add(-6 * time.Hour)
	file := newsFile(test, earliest)
	archive := newsArchive{latest: now, spacing: 18 * time.Minute, count: 11, repeat: true}
	if through, alerts, err := archive.poll(test, file, now); err == nil || !through.Equal(earliest) || alerts != 0 || archive.calls != 2 {
		test.Fatal("repeated full page treated as EOF")
	}
	archive.repeat = false
	for attempt := 1; attempt <= 2; attempt++ {
		scheduled := now.Add(time.Duration(attempt) * time.Minute)
		if through, alerts, err := archive.poll(test, file, scheduled); err != nil || !through.Equal(scheduled) || alerts != archive.count {
			test.Fatal("lost or duplicated an older item across restart")
		}
	}
}

func TestNewsExactlyOneHundredFullPages(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	file := newsFile(test, now.AddDate(0, 0, -90))
	archive := newsArchive{latest: now, spacing: time.Hour, count: 1000, omitPagination: true}
	if through, alerts, err := archive.poll(test, file, now); err != nil || !through.Equal(now) || alerts != archive.count || archive.calls != 101 {
		test.Fatal("missing EOF probe after exactly 100 full pages")
	}
}

func TestNewsDenseRecoveryResumesFromDurableBoundary(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	earliest := now.Add(-20 * time.Minute)
	file := newsFile(test, earliest)
	archive := newsArchive{latest: now, spacing: time.Second, count: 1201}
	through, alerts, err := archive.poll(test, file, now)
	if err != nil || !through.After(earliest) || !through.Before(now) || alerts != int(through.Sub(earliest)/time.Second)+1 || archive.calls > 101 {
		test.Fatal("expected a bounded, complete prefix")
	}
	for attempt := 1; attempt <= 2; attempt++ {
		scheduled := now.Add(time.Duration(attempt) * time.Minute)
		if through, alerts, err := archive.poll(test, file, scheduled); err != nil || !through.Equal(scheduled) || alerts != archive.count || archive.calls > 101 {
			test.Fatal("dense window stalled, lost items or replayed a boundary")
		}
	}
}

func TestNewsIndivisibleWindowFailsClosed(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	earliest := now.Add(-time.Second)
	file := newsFile(test, earliest)
	archive := newsArchive{latest: now, count: 1001}
	if through, alerts, err := archive.poll(test, file, now); err == nil || !through.Equal(earliest) || alerts != 0 || archive.calls > 5 {
		test.Fatal("advanced past an unpageable second")
	}
}

func TestNewsEmptyIntervalsAdvanceOnlyToRequestedEnd(test *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	earliest := now.AddDate(0, 0, -120)
	file := newsFile(test, earliest)
	archive := newsArchive{latest: now.Add(-time.Hour), count: 1}
	if through, alerts, err := archive.poll(test, file, now); err != nil || !through.Equal(earliest.AddDate(0, 0, 90)) || alerts != 0 || archive.calls != 1 {
		test.Fatal("empty prefix advanced beyond its requested window")
	}
	if through, alerts, err := archive.poll(test, file, now); err != nil || !through.Equal(now) || alerts != 1 || archive.calls != 1 {
		test.Fatal("missed news after resuming from an empty prefix")
	}
}
