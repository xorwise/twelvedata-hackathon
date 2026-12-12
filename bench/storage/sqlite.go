package main

import (
	"database/sql"
	"fmt"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

const columns = `id,owner,rule_id,symbol,triggered,detected,details,amount`

type sqliteStore struct {
	*repository.File
	insert, save, inbox *sql.Stmt
}

func openSQLite(path string) (*sqliteStore, error) {
	file, err := repository.Open(path, 1)
	if err != nil {
		return nil, err
	}
	store := &sqliteStore{File: file}
	if err := store.init(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return store, nil
}

func (store *sqliteStore) init() error {
	if err := repository.Init(store.DB); err != nil {
		return err
	}
	var syncMode int
	if err := store.QueryRow(`PRAGMA synchronous`).Scan(&syncMode); err != nil {
		return err
	}
	if syncMode != 2 {
		return fmt.Errorf("SQLite synchronous=%d, want FULL", syncMode)
	}
	var err error
	store.insert, err = store.Prepare(`INSERT INTO alerts(` + columns + `) VALUES(?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	store.save, err = store.Prepare(`INSERT INTO snapshots(symbol,body) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET body=excluded.body`)
	if err != nil {
		return err
	}
	store.inbox, err = store.Prepare(`SELECT ` + columns + ` FROM alerts WHERE owner=? ORDER BY detected,id`)
	return err
}

func (store *sqliteStore) commit(batch transaction) error {
	tx, err := store.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	insert := tx.Stmt(store.insert)
	for _, item := range batch.rows {
		if _, err := insert.Exec(item.ID, item.Owner, item.RuleID, item.Symbol, item.Triggered, item.Detected, item.Details, item.Amount); err != nil {
			return err
		}
	}
	if _, err := tx.Stmt(store.save).Exec(symbol, batch.snapshot); err != nil {
		return err
	}
	return tx.Commit()
}

func (store *sqliteStore) checkpoint() ([]byte, error) {
	var body []byte
	err := store.QueryRow(`SELECT body FROM snapshots WHERE symbol=? AND (SELECT count(*) FROM snapshots)=1`, symbol).Scan(&body)
	return body, err
}

func (store *sqliteStore) scan(owner string, visit func(row) error) error {
	var rows *sql.Rows
	var err error
	if owner == "" {
		rows, err = store.Query(`SELECT ` + columns + ` FROM alerts ORDER BY owner,detected,id`)
	} else {
		rows, err = store.inbox.Query(owner)
	}
	if err != nil {
		return err
	}
	return readSQL(rows, visit)
}

func readSQL(rows *sql.Rows, visit func(row) error) error {
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var item row
		if err := rows.Scan(&item.ID, &item.Owner, &item.RuleID, &item.Symbol, &item.Triggered, &item.Detected, &item.Details, &item.Amount); err != nil {
			return err
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	return rows.Err()
}
