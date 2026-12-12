package repository

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

type File struct {
	*sql.DB
	lock *os.File
}

func Open(path string, connections int) (*File, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("cannot acquire exclusive engine lock for %s: %w", path, err)
	}
	location := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_pragma=synchronous(FULL)&_txlock=immediate"}
	db, err := sql.Open("sqlite", location.String())
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	file := &File{DB: db, lock: lock}
	db.SetMaxOpenConns(connections)
	db.SetMaxIdleConns(connections)
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err != nil || mode != "wal" {
		_ = file.Close()
		return nil, fmt.Errorf("enable WAL (mode %q): %v", mode, err)
	}
	return file, nil
}

func (file *File) Close() error { return errors.Join(file.DB.Close(), file.lock.Close()) }

func Init(db *sql.DB) error {
	_, err := db.Exec(`
CREATE TABLE IF NOT EXISTS rules (
 id TEXT PRIMARY KEY, owner TEXT NOT NULL, created INTEGER NOT NULL, body BLOB NOT NULL, starts BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS snapshots (symbol TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS alerts (
 id INTEGER PRIMARY KEY, owner TEXT NOT NULL, rule_id TEXT NOT NULL, symbol TEXT NOT NULL,
 triggered INTEGER NOT NULL, detected INTEGER NOT NULL, details BLOB NOT NULL, amount INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS inbox ON alerts(owner,detected,id);
CREATE TABLE IF NOT EXISTS daily (
 rule_id TEXT NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
 symbol TEXT NOT NULL, date TEXT NOT NULL, active INTEGER NOT NULL, frame BLOB NOT NULL,
 PRIMARY KEY(rule_id,symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS releases (
 rule_id TEXT NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
 symbol TEXT NOT NULL, external_id TEXT NOT NULL, PRIMARY KEY(rule_id,symbol,external_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS news_cursor (
 symbol TEXT PRIMARY KEY, through INTEGER NOT NULL
) WITHOUT ROWID;`)
	if err != nil {
		return err
	}
	var present bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('alerts') WHERE name='amount')`).Scan(&present); err != nil {
		return err
	}
	if !present {
		_, err = db.Exec(`ALTER TABLE alerts ADD COLUMN amount INTEGER NOT NULL DEFAULT 1`)
	}
	return err
}

type Record struct {
	User    string
	Rule    rule.Rule
	Created time.Time
	Starts  map[string]uint64
}

func Load(db *sql.DB, visit func(Record) error) error {
	rows, err := db.Query(`SELECT owner,created,body,starts FROM rules ORDER BY created,id`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var data, starts []byte
		var created int64
		var record Record
		if err := rows.Scan(&record.User, &created, &data, &starts); err != nil {
			return err
		}
		if err := json.Unmarshal(data, &record.Rule); err != nil {
			return err
		}
		if err := json.Unmarshal(starts, &record.Starts); err != nil {
			return err
		}
		record.Created = time.Unix(0, created).UTC()
		if err := visit(record); err != nil {
			return err
		}
	}
	return rows.Err()
}

func Insert(db *sql.DB, record Record) error {
	data, err := json.Marshal(record.Rule)
	if err != nil {
		return err
	}
	starts, err := json.Marshal(record.Starts)
	if err != nil {
		return err
	}
	_, err = db.Exec(`INSERT INTO rules(id,owner,created,body,starts) VALUES(?,?,?,?,?)`, record.Rule.ID, record.User, record.Created.UnixNano(), data, starts)
	return err
}

type Write struct {
	*sql.Tx
	alert, save *sql.Stmt
	event       fanout
}

func Begin(db *sql.DB) (*Write, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	return &Write{Tx: tx}, nil
}

func (write *Write) Cancel() { _ = write.Rollback() }

type RejectedSymbol struct {
	Symbol string
	Cause  error
}

func (failure *RejectedSymbol) Unwrap() error { return failure.Cause }

func (failure *RejectedSymbol) Error() string {
	return fmt.Sprintf("write rejected for %s; transaction rolled back: %v", failure.Symbol, failure.Cause)
}

func (write *Write) reject(symbol string, err error) error {
	var failure *sqlite.Error
	if errors.As(err, &failure) && failure.Code()&0xff == sqlite3.SQLITE_CONSTRAINT && write.Rollback() == nil {
		return &RejectedSymbol{Symbol: symbol, Cause: err}
	}
	return err
}

func (write *Write) SaveStarts(ruleID string, starts map[string]uint64) error {
	body, err := json.Marshal(starts)
	if err != nil {
		return err
	}
	_, err = write.Exec(`UPDATE rules SET starts=? WHERE id=?`, body, ruleID)
	return err
}

func (write *Write) Save(symbol string, snapshot any) error {
	body, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	if write.save == nil {
		write.save, err = write.Prepare(`INSERT INTO snapshots(symbol,body) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET body=excluded.body`)
		if err != nil {
			return err
		}
	}
	_, err = write.save.Exec(symbol, body)
	if err != nil {
		return write.reject(symbol, err)
	}
	return nil
}

func Read(db interface{ QueryRow(string, ...any) *sql.Row }, symbol string, dest any) error {
	var body []byte
	err := db.QueryRow(`SELECT body FROM snapshots WHERE symbol=?`, symbol).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(body, dest)
}

func (write *Write) Notify(user, id, symbol string, triggered, detected time.Time, values rule.Values) error {
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}
	return write.insert(user, id, symbol, triggered, detected, data, 1)
}

func (write *Write) insert(user, id, symbol string, triggered, detected time.Time, data []byte, count int) error {
	var err error
	if write.alert == nil {
		write.alert, err = write.Prepare(`INSERT INTO alerts(owner,rule_id,symbol,triggered,detected,details,amount) VALUES(?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
	}
	_, err = write.alert.Exec(user, id, symbol, triggered.UnixNano(), detected.UnixNano(), data, count)
	if err != nil {
		return write.reject(symbol, err)
	}
	return nil
}
