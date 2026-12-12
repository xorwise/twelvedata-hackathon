package market

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func (history History) Warmup(ctx context.Context, symbol, interval string, count int) ([]engine.Bar, error) {
	if rule.IsEval(symbol) {
		return nil, errors.New("EVAL: symbols cannot request warm-up")
	}
	length := map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour}[interval]
	if length == 0 {
		return nil, errors.New("unsupported stream interval")
	}
	current := history.now().Truncate(length)
	params := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {outputSize(max(count+1, 512))}, "timezone": {"UTC"}, "end_date": {current.Add(-time.Second).Format("2006-01-02T15:04:05")}}
	rows, err := history.series(ctx, "time_series", params, length)
	if err != nil {
		return nil, err
	}
	seen := make(map[int64]bool)
	bars := make([]engine.Bar, 0, len(rows.Values))
	for _, row := range rows.Values {
		stamp, _ := row["datetime"].(string)
		start, ok := parseInstant(stamp)
		if !ok || !start.Before(current) || seen[start.Unix()] {
			continue
		}
		closePrice, ok := number(row["close"])
		if !ok || closePrice <= 0 || closePrice > 1e100 {
			return nil, errors.New("invalid warm-up close")
		}
		seen[start.Unix()] = true
		bars = append(bars, engine.Bar{Start: start.Unix(), Close: closePrice})
	}
	slices.SortFunc(bars, func(left, right engine.Bar) int { return int(left.Start - right.Start) })
	if len(bars) == 0 {
		return nil, gateway.ErrNotFound
	}
	return bars, nil
}

func parseInstant(raw string) (time.Time, bool) {
	for _, layout := range []string{time.RFC3339Nano, time.DateTime, "2006-01-02T15:04:05"} {
		if stamp, err := time.Parse(layout, raw); err == nil && stamp.Year() >= 1970 && stamp.Year() < 2262 {
			return stamp.UTC(), true
		}
	}
	return time.Time{}, false
}

func canonicalReleaseURL(raw string) string {
	link, err := url.Parse(raw)
	if err != nil || link.Scheme != "https" || link.Hostname() == "" || link.User != nil || strings.HasSuffix(link.Host, ":") {
		return ""
	}
	if port := link.Port(); port != "" {
		if number, err := strconv.ParseUint(port, 10, 16); err != nil || number == 0 {
			return ""
		}
	}
	query, err := url.ParseQuery(link.RawQuery)
	if err != nil {
		return ""
	}
	link.Host = strings.TrimSuffix(strings.ToLower(link.Host), ":443")
	if link.Path == "" {
		link.Path = "/"
	}
	link.Fragment = ""
	link.ForceQuery = false
	link.RawQuery = query.Encode()
	return link.String()
}

func releaseID(raw any, canonical string, stamp time.Time, title string) string {
	switch id := raw.(type) {
	case json.Number:
		return id.String()
	case string:
		if strings.TrimSpace(id) != "" {
			return id
		}
	}
	if canonical == "" {
		canonical = stamp.UTC().Format(time.RFC3339Nano) + "\x00" + title
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(canonical)))
}

const (
	releasePageSize    = 10
	releasePageLimit   = 100
	releaseWindowLimit = 90 * 24 * time.Hour
	releaseDate        = "2006-01-02T15:04:05"
)

var (
	errRepeatedPage = errors.New("repeated full press release page; coverage incomplete")
	errReleaseLimit = errors.New("too many press release pages in poll window")
)

type releasePage struct {
	Items []struct {
		ID    any    `json:"id"`
		Date  string `json:"datetime"`
		Title string `json:"title"`
		URL   string `json:"url"`
	} `json:"press_releases"`
	Pagination struct {
		Current int `json:"current_page"`
		Size    int `json:"per_page"`
	} `json:"pagination"`
}

func (history History) releasePage(ctx context.Context, symbol string, since, through time.Time, page int) (releasePage, error) {
	params := url.Values{"symbol": {symbol}, "outputsize": {strconv.Itoa(releasePageSize)}, "timezone": {"UTC"}, "start_date": {since.Format(releaseDate)}, "page": {strconv.Itoa(page)}}
	if !through.IsZero() {
		params.Set("end_date", through.Format(releaseDate))
	}
	body, err := history.API.Get(ctx, "press_releases", params, 45*time.Second)
	if errors.Is(err, gateway.ErrNotFound) {
		return releasePage{}, nil
	}
	if err != nil {
		return releasePage{}, err
	}
	var result releasePage
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if decoder.Decode(&result) != nil || result.Items == nil {
		return releasePage{}, errors.New("expected a press_releases array")
	}
	if current := result.Pagination.Current; current != 0 && current != page {
		return releasePage{}, fmt.Errorf("expected press release page %d, received %d", page, current)
	}
	if size := result.Pagination.Size; size != 0 && size != releasePageSize || len(result.Items) > releasePageSize {
		return releasePage{}, errors.New("unexpected press release page size")
	}
	return result, nil
}

func (history History) releases(ctx context.Context, symbol string, since, through time.Time) ([]engine.Release, error) {
	if rule.IsEval(symbol) {
		return nil, errors.New("EVAL: symbols cannot request news")
	}
	seen := make(map[string]bool)
	var items []engine.Release
	var incomplete error
	var probedLimit bool
	for page := 1; ; page++ {
		if page > releasePageLimit && through.IsZero() {
			return nil, errReleaseLimit
		}
		result, err := history.releasePage(ctx, symbol, since, through, page)
		if err != nil {
			return nil, err
		}
		if len(result.Items) == 0 {
			break
		}
		before := len(items)
		for _, item := range result.Items {
			stamp, ok := parseInstant(item.Date)
			if !ok || item.Title == "" {
				continue
			}
			canonical := canonicalReleaseURL(item.URL)
			if canonical == "" {
				item.URL = ""
			}
			id := releaseID(item.ID, canonical, stamp, item.Title)
			if seen[id] {
				continue
			}
			seen[id] = true
			items = append(items, engine.Release{Time: stamp, News: rule.News{ID: id, Title: item.Title, URL: item.URL}})
		}
		if page > 1 && len(result.Items) == releasePageSize && len(items) == before {
			incomplete = errRepeatedPage
			break
		}
		if page > releasePageLimit {
			return nil, errReleaseLimit
		}
		if len(result.Items) < releasePageSize || page == releasePageLimit && probedLimit {
			break
		}
		if page == 2 && result.Pagination.Current == page && !through.IsZero() {
			probe, err := history.releasePage(ctx, symbol, since, through, releasePageLimit+1)
			if err != nil {
				return nil, err
			}
			if len(probe.Items) > 0 {
				return nil, errReleaseLimit
			}
			probedLimit = true
		}
	}
	slices.SortStableFunc(items, func(left, right engine.Release) int { return left.Time.Compare(right.Time) })
	return items, incomplete
}

func (history History) Releases(ctx context.Context, symbol string, since time.Time) ([]engine.Release, error) {
	items, err := history.releases(ctx, symbol, since.UTC().Truncate(time.Hour), time.Time{})
	if errors.Is(err, errRepeatedPage) {
		return items, nil
	}
	return items, err
}

func (history History) ReleaseWindow(ctx context.Context, symbol string, cursor engine.NewsCursor, scheduled time.Time) ([]engine.Release, time.Time, error) {
	since := cursor.Since.UTC().Truncate(time.Hour)
	covered := cursor.Through.UTC().Truncate(time.Second)
	if covered.Before(since) {
		covered = since
	}
	through := scheduled.UTC().Truncate(time.Second)
	if through.Before(covered) {
		return nil, time.Time{}, errors.New("press release poll precedes its cursor")
	}
	if limit := covered.Add(releaseWindowLimit); through.After(limit) {
		through = limit
	}
	items, err := history.releases(ctx, symbol, since, through)
	if errors.Is(err, errReleaseLimit) {
		for {
			middle := since.Add(through.Sub(since) / 2).Truncate(time.Second)
			switch {
			case middle.After(covered):
				through = middle
			case since.Before(covered):
				since = covered
			default:
				return nil, time.Time{}, fmt.Errorf("%w: more than %d releases in a one-second interval", errReleaseLimit, releasePageSize*releasePageLimit)
			}
			probe, err := history.releasePage(ctx, symbol, since, through, releasePageLimit+1)
			if err != nil {
				return nil, time.Time{}, err
			}
			if len(probe.Items) == 0 {
				break
			}
		}
		items, err = history.releases(ctx, symbol, since, through)
	}
	if err != nil {
		return nil, time.Time{}, err
	}
	return items, through, nil
}
