package market_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestWarmupReturnsOnlyClosedUTCBars(test *testing.T) {
	for _, check := range []struct {
		interval, current, end, size string
		count                        int
		width                        time.Duration
	}{
		{"1min", "12:37:00", "12:36:59", "512", 14, time.Minute},
		{"5min", "12:35:00", "12:34:59", "1024", 512, 5 * time.Minute},
		{"1h", "12:00:00", "11:59:59", "5000", 4999, time.Hour},
	} {
		test.Run(check.interval, func(test *testing.T) {
			history := historyAt(test, "2026-12-14T19:37:05+07:00", request{
				endpoint: "time_series", ttl: check.width,
				params: query{"symbol": "BTC/USD", "interval": check.interval, "outputsize": check.size, "timezone": "UTC", "end_date": "2026-12-14T" + check.end},
				body: `{"values":[
					{"datetime":"2026-12-14T` + check.current + `","close":null},
					{"datetime":"2026-12-15 00:00:00","close":1},
					{"datetime":"2026-12-14T13:00:00+02:00","close":" 11.5 "},
					{"datetime":"2026-12-14 11:00:00","close":99},
					{"datetime":"2026-12-14 10:00:00","close":10},
					{"datetime":"not a date","close":1}]}`,
			})
			bars, err := history.Warmup(test.Context(), "BTC/USD", check.interval, check.count)
			want := []engine.Bar{
				{Start: instant(test, "2026-12-14T10:00:00Z").Unix(), Close: 10},
				{Start: instant(test, "2026-12-14T11:00:00Z").Unix(), Close: 11.5},
			}
			if err != nil || !slices.Equal(bars, want) {
				test.Fatalf("expected %v, got %v, %v", want, bars, err)
			}
		})
	}
}

func TestWarmupFailures(test *testing.T) {
	const now = "2026-12-12T10:00:00Z"
	if _, err := historyAt(test, now).Warmup(test.Context(), "AAPL", "1day", 10); err == nil {
		test.Fatal("accepted daily interval for stream warm-up")
	}
	for _, closeValue := range []string{`null`, `false`, `0`, `-1`, `"NaN"`, `"+Inf"`, `1e101`} {
		history := historyAt(test, now, request{endpoint: "time_series", body: `{"values":[
			{"datetime":"2026-12-12 09:58:00","close":1},{"datetime":"2026-12-12 09:59:00","close":` + closeValue + `}]}`})
		if bars, err := history.Warmup(test.Context(), "AAPL", "1min", 2); err == nil || bars != nil {
			test.Errorf("close %s: expected failure without partial bars, got %v, %v", closeValue, bars, err)
		}
	}
	failure := errors.New("upstream failure")
	history := historyAt(test, now, request{endpoint: "time_series", err: failure})
	if _, err := history.Warmup(test.Context(), "AAPL", "1h", 2); !errors.Is(err, failure) {
		test.Fatalf("lost upstream error: %v", err)
	}
	history = historyAt(test, now, request{endpoint: "time_series", body: `{"values":[{"datetime":"2026-12-12T10:00:00Z","close":3}]}`})
	if _, err := history.Warmup(test.Context(), "AAPL", "1h", 2); !errors.Is(err, gateway.ErrNotFound) {
		test.Fatalf("expected no usable warm-up at the exact hour, got %v", err)
	}
}

func fullNewsPage(offset int) string {
	var rows []string
	for minute := 10; minute >= 1; minute-- {
		rows = append(rows, fmt.Sprintf(`{"id":%d,"title":"Release %d","datetime":"2026-12-13 00:%02d:00"}`, offset+minute, minute, minute))
	}
	return `{"press_releases":[` + strings.Join(rows, ",") + `]}`
}

func newsPage(page, body string) request {
	return request{endpoint: "press_releases", ttl: 45 * time.Second, body: body,
		params: query{"symbol": "AAPL", "timezone": "UTC", "start_date": "2026-12-12T23:00:00", "outputsize": "10", "page": page}}
}

func TestReleasesMergeOverlappingPagesInUTC(test *testing.T) {
	history := historyAt(test, "2026-12-13T00:30:00Z", newsPage("1", fullNewsPage(0)), newsPage("2", `{"press_releases":[
		{"id":"1","title":"Changed title","datetime":"2026-12-13T00:01:00Z"},
		{"id":"early","title":"Results","datetime":"2026-12-13T01:45:00.123+02:00","url":"https://example.com/results"},
		{"title":"No ID","datetime":"2026-12-12T23:55:00","url":"http://example.com"},
		{"id":"","title":"No ID","datetime":"2026-12-12T23:55:00"},
		{"title":"Missing time"},{"datetime":"2026-12-13 00:00:00"},
		{"title":"Out of range","datetime":"2262-01-01T00:00:00Z"}]}`))
	items, err := history.Releases(test.Context(), "AAPL", instant(test, "2026-12-13T06:42:11+07:00"))
	if err != nil || len(items) != 12 {
		test.Fatalf("expected 12 unique releases, got %+v, %v", items, err)
	}
	want := rule.News{ID: "early", Title: "Results", URL: "https://example.com/results"}
	if items[0].News != want || items[0].Time != instant(test, "2026-12-12T23:45:00.123Z") {
		test.Errorf("lost offset, precision or HTTPS URL: %+v", items[0])
	}
	if items[1].News.Title != "No ID" || items[1].News.ID == "" || items[1].News.URL != "" {
		test.Errorf("missing fallback ID or unsafe URL: %+v", items[1])
	}
	for index, item := range items[2:] {
		if item.News.ID != fmt.Sprint(index+1) || item.News.Title != fmt.Sprintf("Release %d", index+1) || item.Time.Location() != time.UTC {
			test.Errorf("incorrect release at index %d: %+v", index+2, item)
		}
	}
}

func TestReleasesPreferProviderIDThenCanonicalURL(test *testing.T) {
	const now = "2026-12-13T00:30:00Z"
	since := instant(test, "2026-12-12T23:42:11Z")
	history := historyAt(test, now, newsPage("1", `{"press_releases":[
		{"datetime":"2026-12-13 00:01:00","title":"Guidance","url":"https://EXAMPLE.com:443/news?year=2026&id=42#details"},
		{"datetime":"2026-12-13 00:01:00","title":"Guidance","url":"https://example.com/news?id=43&year=2026"},
		{"id":"explicit","datetime":"2026-12-13 00:01:00","title":"Guidance","url":"https://example.com/news?id=43&year=2026"},
		{"datetime":"2026-12-13 00:02:00","title":"Updated","url":"https://example.com/news?id=42&year=2026"}]}`))
	items, err := history.Releases(test.Context(), "AAPL", since)
	if err != nil || len(items) != 3 || items[0].News.ID == "" || items[0].News.ID == items[1].News.ID || items[2].News.ID != "explicit" {
		test.Fatalf("expected two distinct URLs and an explicit ID, got %+v, %v", items, err)
	}
	if items[0].News.URL != "https://EXAMPLE.com:443/news?year=2026&id=42#details" {
		test.Fatalf("canonicalization changed the original link: %+v", items[0])
	}
	next := historyAt(test, now, newsPage("1", `{"press_releases":[
		{"id":"","datetime":"2026-12-13 00:03:00","title":"Revision","url":"https://example.com/news?id=42&year=2026#new"}]}`))
	repeat, err := next.Releases(test.Context(), "AAPL", since)
	if err != nil || len(repeat) != 1 || repeat[0].News.ID != items[0].News.ID {
		test.Fatalf("URL identity changed between polls: %+v, %v", repeat, err)
	}
}

func TestReleasesFallbackUsesUTCAndTitleWithoutUnsafeLinks(test *testing.T) {
	history := historyAt(test, "2026-12-13T00:30:00Z", newsPage("1", `{"press_releases":[
		{"datetime":"2026-12-13T07:01:00.123+07:00","title":"Guidance","url":"https://bad@host.example/story"},
		{"datetime":"2026-12-13 00:01:00.123000","title":"Guidance","url":"https://host.example/%ZZ"},
		{"datetime":"2026-12-13T00:01:00.123Z","title":"Guidance","url":"https://host.example/?id=%ZZ"},
		{"datetime":"2026-12-13T00:01:00.123Z","title":"Guidance","url":"https://host.example:88888/"},
		{"datetime":"2026-12-13T00:01:00.123Z","title":"Guidance","url":"http://host.example/story"},
		{"id":"   ","datetime":"2026-12-13T00:01:00.123Z","title":"Guidance"},
		{"datetime":"2026-12-13T00:01:00.123Z","title":"Results","url":"javascript:bad()"},
		{"datetime":"2026-12-13T00:01:00.123000001Z","title":"Guidance","url":"//host.example/story"}]}`))
	items, err := history.Releases(test.Context(), "AAPL", instant(test, "2026-12-12T23:42:11Z"))
	if err != nil || len(items) != 3 || items[1].News.Title != "Results" || !items[2].Time.After(items[0].Time) {
		test.Fatalf("expected one ID per instant and title, got %+v, %v", items, err)
	}
	for _, item := range items {
		if item.News.URL != "" || item.News.ID == "" {
			test.Fatalf("unsafe URL or empty fallback ID: %+v", item)
		}
	}
}

func TestReleasesPaginationStopsAndPropagatesFailures(test *testing.T) {
	failure := errors.New("upstream failure")
	for _, check := range []struct {
		name, body string
		upstream   error
		wantError  bool
	}{
		{"repeated full page", fullNewsPage(0), nil, false},
		{"empty page", `{"press_releases":[]}`, nil, false},
		{"not found", "", gateway.ErrNotFound, false},
		{"invalid response", `{"press_releases":null}`, nil, true},
		{"service failure", "", failure, true},
	} {
		test.Run(check.name, func(test *testing.T) {
			second := newsPage("2", check.body)
			second.err = check.upstream
			history := historyAt(test, "2026-12-13T00:30:00Z", newsPage("1", fullNewsPage(0)), second)
			items, err := history.Releases(test.Context(), "AAPL", instant(test, "2026-12-12T23:42:11Z"))
			if check.wantError {
				if err == nil || items != nil || (check.upstream != nil && !errors.Is(err, check.upstream)) {
					test.Fatalf("expected failure without a partial poll, got %+v, %v", items, err)
				}
			} else if err != nil || len(items) != 10 {
				test.Fatalf("expected one complete page, got %d items, %v", len(items), err)
			}
		})
	}
}

func TestReleasesRejectsUnboundedPagination(test *testing.T) {
	var calls []request
	for page := 1; page <= 100; page++ {
		calls = append(calls, newsPage(fmt.Sprint(page), fullNewsPage((page-1)*10)))
	}
	history := historyAt(test, "2026-12-13T00:30:00Z", calls...)
	items, err := history.Releases(test.Context(), "AAPL", instant(test, "2026-12-12T23:42:11Z"))
	if err == nil || !strings.Contains(err.Error(), "too many") || items != nil {
		test.Fatalf("expected an explicit pagination limit, got %d items, %v", len(items), err)
	}
}

func TestReleasesContinueAfterMalformedPageAndPreserveLargeIDs(test *testing.T) {
	bad := strings.ReplaceAll(fullNewsPage(0), "2026-12-13", "invalid")
	history := historyAt(test, "2026-12-13T00:30:00Z", newsPage("1", bad), newsPage("2", `{"press_releases":[
		{"id":9007199254740992,"datetime":"2026-12-13 00:01:00","title":"Guidance","url":"https://invalid@host.com"},
		{"id":9007199254740993,"datetime":"2026-12-13 00:01:00","title":"Results","url":"https:///broken"}]}`))
	items, err := history.Releases(test.Context(), "AAPL", instant(test, "2026-12-12T23:42:11Z"))
	if err != nil || len(items) != 2 || items[0].News.ID != "9007199254740992" || items[1].News.ID != "9007199254740993" || items[0].News.URL != "" || items[1].News.URL != "" {
		test.Fatalf("expected two distinct articles and no unsafe URLs: %+v, %v", items, err)
	}
}
