package engine

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Release struct {
	Time time.Time
	News rule.News
}

type NewsCursor struct {
	Since   time.Time
	Through time.Time
}

func (engine *Engine) NewsCursor(symbol string, earliest time.Time) (NewsCursor, error) {
	cursor := NewsCursor{Since: earliest, Through: earliest.Truncate(time.Second)}
	var through int64
	err := engine.db.QueryRow(`SELECT through FROM news_cursor WHERE symbol=?`, symbol).Scan(&through)
	if errors.Is(err, sql.ErrNoRows) {
		return cursor, nil
	}
	if err != nil {
		return NewsCursor{}, err
	}
	if stamp := time.Unix(through, 0).UTC(); stamp.After(cursor.Through) {
		cursor.Through = stamp
	}
	if overlap := cursor.Through.Truncate(time.Hour).Add(-time.Hour); overlap.After(earliest) {
		cursor.Since = overlap
	}
	return cursor, nil
}

func (engine *Engine) NewsSince(symbol string, earliest time.Time) (time.Time, error) {
	cursor, err := engine.NewsCursor(symbol, earliest)
	return cursor.Since, err
}

const newsBatchSize = 128

func (engine *Engine) ObserveNews(symbol string, through time.Time, items []Release, subs ...*Subscription) error {
	return engine.ObserveNewsContext(context.Background(), symbol, through, items, subs...)
}

func (engine *Engine) ObserveNewsContext(ctx context.Context, symbol string, through time.Time, items []Release, subs ...*Subscription) error {
	if len(items) == 0 || len(subs) == 0 {
		return engine.newsBatch(ctx, symbol, through, nil, nil)
	}
	for len(items) > 0 {
		block := items[:min(newsBatchSize, len(items))]
		items = items[len(block):]
		for remaining := subs; len(remaining) > 0; {
			group := remaining[:min(newsBatchSize/len(block), len(remaining))]
			remaining = remaining[len(group):]
			var checkpoint time.Time
			if len(items) == 0 && len(remaining) == 0 {
				checkpoint = through
			}
			if err := engine.newsBatch(ctx, symbol, checkpoint, block, group); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *Engine) newsBatch(ctx context.Context, symbol string, checkpoint time.Time, items []Release, subs []*Subscription) error {
	if err := engine.lockWriter(); err != nil {
		return err
	}
	defer engine.writer.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	write, err := repository.Begin(engine.db)
	if err != nil {
		return err
	}
	defer write.Cancel()
	var fired uint64
	if len(items) > 0 {
		fired, err = engine.publishNews(write, symbol, items, subs)
		if err != nil {
			return err
		}
	}
	if !checkpoint.IsZero() {
		if _, err := write.Exec(`INSERT INTO news_cursor(symbol,through) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET through=excluded.through WHERE through<excluded.through`, symbol, checkpoint.Unix()); err != nil {
			return err
		}
	}
	if err := engine.commit(write, commitWitness{}); err != nil {
		return err
	}
	engine.stats.alerts.Add(fired)
	return nil
}

func (engine *Engine) publishNews(write *repository.Write, symbol string, items []Release, subs []*Subscription) (uint64, error) {
	insert, err := write.Prepare(`INSERT INTO releases(rule_id,symbol,external_id) VALUES(?,?,?) ON CONFLICT(rule_id,symbol,external_id) DO NOTHING`)
	if err != nil {
		return 0, err
	}
	var fired uint64
	now := time.Now().UTC()
	for _, sub := range subs {
		id := sub.Plan.Rule.ID
		if engine.users[sub.User].lookup(id) != sub {
			continue
		}
		created := sub.Created.Truncate(time.Second)
		for _, item := range items {
			if item.Time.Before(created) || item.Time.After(now) {
				continue
			}
			result, err := insert.Exec(id, symbol, item.News.ID)
			if err != nil {
				return 0, err
			}
			changed, err := result.RowsAffected()
			if err != nil {
				return 0, err
			}
			if changed == 0 {
				continue
			}
			values := rule.Values{Name: sub.Plan.Rule.Name, Condition: sub.Plan.Rule.Condition, News: &item.News}
			if err := write.Notify(sub.User, id, symbol, item.Time, now, values); err != nil {
				return 0, err
			}
			fired++
		}
	}
	return fired, nil
}
