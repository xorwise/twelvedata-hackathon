package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

const (
	cacheBudget   = 256 << 20
	pruneInterval = 8 << 20
	rowCost       = 4096
	negativeTTL   = 15 * time.Minute
	partialTTL    = time.Minute
)

type budget struct {
	minute  int64
	used    int
	blocked bool
}

func (client *Client) initStorage() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := client.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS gateway_budget (
			id INTEGER PRIMARY KEY, minute INTEGER NOT NULL, used INTEGER NOT NULL, blocked INTEGER NOT NULL
		);
		INSERT OR IGNORE INTO gateway_budget VALUES (1, 0, 0, 0);
		CREATE TABLE IF NOT EXISTS gateway_cache (
			key BLOB UNIQUE NOT NULL, fetched INTEGER NOT NULL, expires INTEGER NOT NULL, body BLOB
		);
		CREATE INDEX IF NOT EXISTS gateway_expiry ON gateway_cache(expires);`)
	if err != nil {
		return err
	}
	if err := client.readBudget(ctx); err != nil {
		return err
	}
	return client.prune(ctx, cacheBudget)
}

func (client *Client) readBudget(ctx context.Context) error {
	var current budget
	err := client.db.QueryRowContext(ctx, `SELECT minute, used, blocked FROM gateway_budget WHERE id = 1`).
		Scan(&current.minute, &current.used, &current.blocked)
	if err == nil {
		client.mu.Lock()
		client.record(current)
		client.mu.Unlock()
	}
	return err
}

func (client *Client) record(current budget) {
	if current.minute > client.window.minute {
		client.window = current
	} else if current.minute == client.window.minute {
		client.window.used = max(current.used, client.window.used)
		client.window.blocked = current.blocked || client.window.blocked
	}
}

func (client *Client) reserve(ctx context.Context) error {
	current := budget{minute: client.now().Unix() / 60}
	err := client.db.QueryRowContext(ctx, `
		UPDATE gateway_budget SET minute = ?1, used = CASE WHEN minute = ?1 THEN used + 1 ELSE 1 END, blocked = 0
		WHERE id = 1 AND (minute < ?1 OR (minute = ?1 AND used < ?2 AND blocked = 0))
		RETURNING used`, current.minute, client.stats.Limit).Scan(&current.used)
	if errors.Is(err, sql.ErrNoRows) && client.readBudget(ctx) == nil {
		return errLimited
	}
	if err != nil {
		return errStorage
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	client.record(current)
	if client.window.blocked || client.now().Unix()/60 != current.minute {
		return errLimited
	}
	client.stats.Requests++
	return nil
}

func (client *Client) blockMinute() {
	current := budget{minute: client.now().Unix() / 60, blocked: true}
	client.mu.Lock()
	client.record(current)
	client.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.db.ExecContext(ctx, `
		UPDATE gateway_budget SET minute = ?1, used = CASE WHEN minute = ?1 THEN used ELSE 0 END, blocked = 1
		WHERE id = 1 AND minute <= ?1`, current.minute)
	if err != nil {
		client.cacheError()
	}
}

func (client *Client) lookup(call *flight, ttl time.Duration, start time.Time) {
	key := sha256.Sum256([]byte(call.target))
	var fetched int64
	var body []byte
	err := client.db.QueryRowContext(call.ctx, `
		SELECT fetched, body FROM gateway_cache WHERE key = ? AND expires > ? AND fetched >= ?`,
		key[:], start.UnixNano(), start.Add(-ttl).UnixNano()).Scan(&fetched, &body)
	checkSeries := fetched <= start.Add(-partialTTL).UnixNano() || strings.Contains(call.target, "timezone=UTC")
	stale := err == nil && len(body) > 0 && checkSeries && incompleteSeries(call.target, body)
	client.mu.Lock()
	defer client.mu.Unlock()
	if call.ctx.Err() != nil {
		return
	}
	if stale || errors.Is(err, sql.ErrNoRows) {
		client.enqueue(call)
		return
	}
	if err != nil {
		client.stats.CacheErrors++
		client.finish(call, nil, errStorage)
		return
	}
	call.cachedAt = time.Unix(0, fetched)
	if len(body) == 0 {
		err = ErrNotFound
	}
	client.finish(call, body, err)
}

func (client *Client) store(call *flight, body []byte) {
	client.mu.Lock()
	ttl := call.ttl
	client.mu.Unlock()
	if ttl <= 0 {
		return
	}
	if len(body) == 0 {
		ttl = min(ttl, negativeTTL)
	} else if ttl > partialTTL && incompleteSeries(call.target, body) {
		ttl = partialTTL
	}
	key := sha256.Sum256([]byte(call.target))
	now := client.now()
	_, err := client.db.ExecContext(call.ctx, `
		INSERT OR REPLACE INTO gateway_cache(key, fetched, expires, body) VALUES (?, ?, ?, ?)`,
		key[:], now.UnixNano(), now.Add(ttl).UnixNano(), body)
	if err == nil {
		cost := uint64(len(body) + rowCost)
		if client.cacheBytes.Add(cost)%pruneInterval < cost {
			err = client.prune(call.ctx, cacheBudget)
		}
	}
	if err != nil && call.ctx.Err() == nil {
		client.cacheError()
	}
}

func incompleteSeries(target string, body []byte) bool {
	if !strings.Contains(target, "interval=") {
		return false
	}
	request, err := url.Parse(target)
	if err != nil {
		return false
	}
	params := request.Query()
	interval := params.Get("interval")
	end := params.Get("end_date")
	date, clock, _ := strings.Cut(end, "T")
	if interval == "" || date == "" {
		return false
	}
	if endpoint := path.Base(request.Path); endpoint != "time_series" {
		return interval == "1day" && missingIndicatorOutput(endpoint, date, body)
	}
	var series struct {
		Values []struct {
			Date  string `json:"datetime"`
			Close any    `json:"close"`
		} `json:"values"`
	}
	if json.Unmarshal(body, &series) != nil {
		return true
	}
	continuous := strings.Contains(params.Get("symbol"), "/")
	requireDate := continuous || clock == "23:59:59"
	cutoff := seriesInstant(end)
	var expected time.Time
	if continuous && params.Get("timezone") == "UTC" {
		width := map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour}[interval]
		if width > 0 {
			expected = cutoff.Truncate(width)
		}
	}
	found := false
	for _, row := range series.Values {
		if interval == "1day" {
			if len(row.Date) < 10 || row.Date[:10] > date {
				continue
			}
			if _, err := time.Parse(time.DateOnly, row.Date[:10]); err != nil {
				return true
			}
			found = found || !requireDate || row.Date[:10] == date
		} else if stamp := seriesInstant(row.Date); stamp.IsZero() || !cutoff.IsZero() && stamp.After(cutoff) {
			continue
		} else {
			found = found || expected.IsZero() || stamp.Equal(expected)
		}
		closePrice, ok := seriesNumber(row.Close)
		if !ok || closePrice <= 0 || closePrice > 1e100 {
			return true
		}
	}
	return !found
}

func seriesInstant(raw string) time.Time {
	for _, layout := range []string{time.DateTime, time.RFC3339Nano, "2006-01-02T15:04:05"} {
		if stamp, err := time.Parse(layout, raw); err == nil && stamp.Year() >= 1970 && stamp.Year() < 2262 {
			return stamp
		}
	}
	return time.Time{}
}

func missingIndicatorOutput(endpoint, date string, body []byte) bool {
	var series struct {
		Values []map[string]any `json:"values"`
	}
	if json.Unmarshal(body, &series) != nil {
		return true
	}
	for _, row := range series.Values {
		stamp, _ := row["datetime"].(string)
		if !strings.HasPrefix(stamp, date) {
			continue
		}
		for _, column := range indicator.OutputColumns(endpoint) {
			if _, ok := seriesNumber(row[column]); !ok {
				return true
			}
		}
		return false
	}
	return true
}

func seriesNumber(raw any) (float64, bool) {
	switch value := raw.(type) {
	case float64:
		return value, true
	case string:
		number, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		return number, err == nil && !math.IsNaN(number) && !math.IsInf(number, 0)
	default:
		return 0, false
	}
}

func (client *Client) prune(ctx context.Context, capacity int) error {
	if _, err := client.db.ExecContext(ctx, `DELETE FROM gateway_cache WHERE expires <= ?`, client.now().UnixNano()); err != nil {
		return err
	}
	_, err := client.db.ExecContext(ctx, `
		DELETE FROM gateway_cache WHERE rowid <= (
			SELECT max(rowid) FROM (
				SELECT rowid, sum(? + coalesce(length(body), 0)) OVER (ORDER BY rowid DESC) AS bytes
				FROM gateway_cache
			) WHERE bytes > ?
		)`, rowCost, capacity)
	return err
}

func (client *Client) cacheError() {
	client.mu.Lock()
	client.stats.CacheErrors++
	client.mu.Unlock()
}
