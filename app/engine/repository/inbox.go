package repository

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

type Alert struct {
	ID        string          `json:"alert_id"`
	RuleID    string          `json:"rule_id"`
	Symbol    string          `json:"symbol"`
	Triggered time.Time       `json:"triggered_at"`
	Detected  time.Time       `json:"detected_at"`
	Values    json.RawMessage `json:"values"`
}

type cursor struct {
	stamp, next, upper int64
	skip               int
}

func (at *cursor) tail(ctx context.Context, db *sql.DB, user string, limit int) error {
	rows, err := db.QueryContext(ctx, `SELECT detected,id,amount FROM alerts WHERE owner=? AND detected>=? AND id<=?
		ORDER BY detected DESC,id DESC LIMIT ?`, user, at.stamp, at.upper, limit)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var count int
		if err := rows.Scan(&at.stamp, &at.next, &count); err != nil {
			return err
		}
		limit -= count
		if limit <= 0 {
			at.skip = -limit
			break
		}
	}
	return rows.Err()
}

func unpack(page []Alert, alert Alert, count, skip int) ([]Alert, error) {
	if count < 1 || count > blockSize || skip < 0 || skip >= count {
		return nil, errors.New("invalid alert block size")
	}
	if len(alert.Values) != 0 && alert.Values[0] == blockV1 {
		return unpackV1(page, alert, count, skip)
	}
	if count == 1 && skip == 0 {
		if !json.Valid(alert.Values) {
			return nil, errBlock
		}
		return append(page, alert), nil
	}
	base, rest := alert.ID, alert.Values
	for pos := range count {
		line, tail, more := bytes.Cut(rest, []byte{'\n'})
		if more != (pos+1 < count) || len(line) == 0 {
			return nil, errors.New("inconsistent alert block length")
		}
		rest = tail
		if pos < skip {
			continue
		}
		if pos != 0 {
			id, data, ok := bytes.Cut(line, []byte{'\t'})
			if !ok || len(id) == 0 || len(data) == 0 {
				return nil, errors.New("incomplete alert block item")
			}
			alert.ID = base + "." + strconv.Itoa(pos)
			alert.RuleID, line = string(id), data
		}
		if !json.Valid(line) {
			return nil, errBlock
		}
		alert.Values = line[:len(line):len(line)]
		page = append(page, alert)
	}
	return page, nil
}

var errBlock = errors.New("damaged alert block")

type payload []byte

func (body *payload) field() []byte {
	size, width := binary.Uvarint(*body)
	if width <= 0 || size == 0 || size > uint64(len(*body)-width) {
		return nil
	}
	end := width + int(size)
	text := (*body)[width:end:end]
	*body = (*body)[end:]
	return text
}

func unpackV1(page []Alert, alert Alert, count, skip int) ([]Alert, error) {
	if len(alert.Values) < 17 {
		return nil, errBlock
	}
	previous := math.Float64frombits(binary.LittleEndian.Uint64(alert.Values[1:]))
	current := rule.Frame{Valid: true, Price: math.Float64frombits(binary.LittleEndian.Uint64(alert.Values[9:]))}
	if !(current.Price > 0) || math.IsInf(current.Price, 0) || math.IsNaN(previous) || previous < 0 || math.IsInf(previous, 0) {
		return nil, errBlock
	}
	body := payload(alert.Values[17:])
	base := alert.ID
	var evidence []byte
	var proof proofColumns
	for pos := range count {
		if pos != 0 {
			id := body.field()
			if id == nil {
				return nil, errBlock
			}
			if pos >= skip {
				alert.ID, alert.RuleID = base+"."+strconv.Itoa(pos), string(id)
			}
		}
		if len(body) == 0 {
			return nil, errBlock
		}
		flags := body[0]
		body = body[1:]
		switch flags {
		case compoundProof:
			values, err := proof.decode(&body, current.Price)
			if err != nil {
				return nil, err
			}
			alert.Values = values
		case 0:
			alert.Values = body.field()
			if !json.Valid(alert.Values) {
				return nil, errBlock
			}
		default:
			width := int(flags >> 2)
			if width == 0 || len(body) < width+8 {
				return nil, errBlock
			}
			gate := rule.PriceGate{Op: string(body[:width]), Reversed: flags&2 != 0, Level: math.Float64frombits(binary.LittleEndian.Uint64(body[width:]))}
			body = body[width+8:]
			name := body.field()
			prev := rule.Frame{Price: previous, Valid: flags&1 != 0}
			if name == nil || !rule.ValidComparison(gate.Op) || math.IsNaN(gate.Level) || math.IsInf(gate.Level, 0) || prev.Valid && previous == 0 {
				return nil, errBlock
			}
			if pos < skip {
				continue
			}
			if evidence == nil {
				evidence = make([]byte, 0, 320*(count-skip))
			}
			start := len(evidence)
			var err error
			evidence, err = gate.AppendFiring(evidence, string(name), prev, current)
			if err != nil {
				return nil, err
			}
			alert.Values = evidence[start:len(evidence):len(evidence)]
		}
		if pos >= skip {
			page = append(page, alert)
		}
	}
	if len(body) != 0 {
		return nil, errBlock
	}
	return page, nil
}

func Inbox(ctx context.Context, db *sql.DB, user string, since time.Time, limit int, visit func(Alert) error) error {
	at := cursor{stamp: since.UnixNano()}
	if err := db.QueryRowContext(ctx, `SELECT coalesce(max(id),0) FROM alerts`).Scan(&at.upper); err != nil || at.upper == 0 {
		return err
	}
	if limit > 0 {
		if err := at.tail(ctx, db, user, limit); err != nil {
			return err
		}
	}
	const pageSize = 256
	var page []Alert
	for {
		rows, err := db.QueryContext(ctx, `SELECT id,rule_id,symbol,triggered,detected,details,amount FROM alerts
			WHERE owner=? AND (detected,id)>=(?,?) AND id<=? ORDER BY detected,id LIMIT ?`, user, at.stamp, at.next, at.upper, pageSize)
		if err != nil {
			return err
		}
		page = page[:0]
		size := 0
		for size < 1<<20 && len(page) < pageSize && rows.Next() {
			var id, triggered int64
			var count int
			var details []byte
			var alert Alert
			if err := rows.Scan(&id, &alert.RuleID, &alert.Symbol, &triggered, &at.stamp, &details, &count); err != nil {
				_ = rows.Close()
				return err
			}
			alert.ID = "a" + strconv.FormatInt(id, 10)
			alert.Values = details
			alert.Triggered = time.Unix(0, triggered).UTC()
			alert.Detected = time.Unix(0, at.stamp).UTC()
			if page == nil {
				capacity := pageSize
				if limit > 0 {
					capacity = min(pageSize, limit)
				} else if count == 1 {
					capacity = 8
				}
				page = make([]Alert, 0, capacity)
			}
			start := len(page)
			page, err = unpack(page, alert, count, at.skip)
			if err != nil {
				_ = rows.Close()
				return err
			}
			for _, item := range page[start:] {
				size += len(item.Values)
			}
			at.next, at.skip = id+1, 0
		}
		if err := errors.Join(rows.Close(), rows.Err()); err != nil {
			return err
		}
		for _, alert := range page {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(alert); err != nil {
				return err
			}
		}
		if len(page) < pageSize && size < 1<<20 {
			return ctx.Err()
		}
		clear(page)
	}
}
