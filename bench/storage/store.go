package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/cockroachdb/pebble/v2"
	bolt "go.etcd.io/bbolt"
)

type store interface {
	commit(transaction) error
	checkpoint() ([]byte, error)
	scan(owner string, visit func(row) error) error
	Close() error
}

func openStore(kind, dir string, fresh bool) (store, error) {
	switch kind {
	case "sqlite":
		return openSQLite(filepath.Join(dir, "alerts.sqlite"))
	case "bbolt":
		db, err := bolt.Open(filepath.Join(dir, "alerts.db"), 0600, nil)
		if err != nil {
			return nil, err
		}
		if fresh {
			err = db.Update(func(tx *bolt.Tx) error {
				_, err := tx.CreateBucket(bucket)
				return err
			})
			if err != nil {
				_ = db.Close()
				return nil, err
			}
		}
		return boltStore{db}, nil
	case "pebble":
		db, err := pebble.Open(dir, &pebble.Options{DisableWAL: false, ErrorIfNotExists: !fresh})
		if err != nil {
			return nil, err
		}
		return pebbleStore{db}, nil
	default:
		return nil, fmt.Errorf("unknown engine %q", kind)
	}
}

type pair struct{ key, value []byte }

type transaction struct {
	rows     []row
	items    []pair
	snapshot []byte
}

var checkpointKey = []byte("s" + symbol)

func prefix(owner string) []byte {
	if owner == "" {
		return nil
	}
	return []byte("a" + owner + "\x00")
}

func prebuild(rows []row, snapshot []byte) transaction {
	items := make([]pair, 0, len(rows)+1)
	for _, item := range rows {
		key := binary.BigEndian.AppendUint64(prefix(item.Owner), uint64(item.Detected))
		key = binary.BigEndian.AppendUint64(key, uint64(item.ID))
		value := make([]byte, 0, 18+len(item.RuleID)+len(item.Symbol)+len(item.Details))
		value = binary.BigEndian.AppendUint64(value, uint64(item.Triggered))
		value = binary.BigEndian.AppendUint64(value, uint64(item.Amount))
		value = append(value, item.RuleID...)
		value = append(value, 0)
		value = append(value, item.Symbol...)
		value = append(value, 0)
		value = append(value, item.Details...)
		items = append(items, pair{key, value})
	}
	items = append(items, pair{checkpointKey, snapshot})
	return transaction{rows, items, snapshot}
}

func readPair(key, value []byte, visit func(row) error) error {
	if bytes.Equal(key, checkpointKey) {
		return nil
	}
	owner, suffix, ok := bytes.Cut(key, []byte{0})
	if !ok || len(owner) < 2 || owner[0] != 'a' || len(suffix) != 16 || len(value) < 16 {
		return errors.New("malformed alert key or header")
	}
	ruleID, rest, ok := bytes.Cut(value[16:], []byte{0})
	name, details, found := bytes.Cut(rest, []byte{0})
	if !ok || !found {
		return errors.New("malformed alert value")
	}
	return visit(row{
		ID: int64(binary.BigEndian.Uint64(suffix[8:])), Owner: string(owner[1:]),
		Detected: int64(binary.BigEndian.Uint64(suffix)), Triggered: int64(binary.BigEndian.Uint64(value)),
		Amount: int64(binary.BigEndian.Uint64(value[8:])), RuleID: string(ruleID), Symbol: string(name), Details: bytes.Clone(details),
	})
}

var bucket = []byte("data")

type boltStore struct{ *bolt.DB }

func (store boltStore) commit(batch transaction) error {
	return store.Update(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucket)
		for _, item := range batch.items {
			if err := data.Put(item.key, item.value); err != nil {
				return err
			}
		}
		return nil
	})
}

func (store boltStore) checkpoint() ([]byte, error) {
	var body []byte
	err := store.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucket)
		if data == nil || data.Get(checkpointKey) == nil {
			return errors.New("missing bbolt checkpoint")
		}
		body = bytes.Clone(data.Get(checkpointKey))
		return nil
	})
	return body, err
}

func (store boltStore) scan(owner string, visit func(row) error) error {
	start := prefix(owner)
	return store.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(bucket).Cursor()
		for key, value := cursor.Seek(start); key != nil && bytes.HasPrefix(key, start); key, value = cursor.Next() {
			if err := readPair(key, value, visit); err != nil {
				return err
			}
		}
		return nil
	})
}

type pebbleStore struct{ *pebble.DB }

func (store pebbleStore) commit(batch transaction) error {
	write := store.NewBatch()
	defer func() { _ = write.Close() }()
	for _, item := range batch.items {
		if err := write.Set(item.key, item.value, nil); err != nil {
			return err
		}
	}
	return write.Commit(pebble.Sync)
}

func (store pebbleStore) checkpoint() ([]byte, error) {
	body, closer, err := store.Get(checkpointKey)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(body), closer.Close()
}

func (store pebbleStore) scan(owner string, visit func(row) error) (err error) {
	options := &pebble.IterOptions{LowerBound: prefix(owner)}
	if owner != "" {
		options.UpperBound = []byte("a" + owner + "\x01")
	}
	iterator, err := store.NewIter(options)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, iterator.Close()) }()
	for valid := iterator.First(); valid; valid = iterator.Next() {
		value, err := iterator.ValueAndErr()
		if err != nil {
			return err
		}
		if err := readPair(iterator.Key(), value, visit); err != nil {
			return err
		}
	}
	return iterator.Error()
}
