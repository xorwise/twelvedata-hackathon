package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestMain(suite *testing.M) {
	if len(os.Args) == 3 && (os.Args[1] == "worker" || os.Args[1] == "recover") {
		main()
		return
	}
	os.Exit(suite.Run())
}

func TestReplayAndCrash(test *testing.T) {
	fixture := func() input {
		test.Helper()
		data, err := prepare(filepath.Join(test.TempDir(), "source.db"), 2048, 8, 2, 3)
		if err != nil {
			test.Fatal(err)
		}
		return data
	}
	data := fixture()
	if !reflect.DeepEqual(data, fixture()) {
		test.Fatal("source is not deterministic")
	}
	expected, err := data.expected()
	if err != nil {
		test.Fatal(err)
	}
	block := data.Phases[2].Template
	if len(block) != 1 || expected.Receipts != 2*(1+9+block[0].Amount)+3*2048 {
		test.Fatalf("wrong shape: %+v", expected)
	}
	for _, kind := range engines {
		test.Run(kind, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), time.Minute)
			defer cancel()
			root := test.TempDir()
			result, err := exercise(ctx, root, kind, workload{data, expected})
			if err != nil {
				test.Fatal(err)
			}
			if result.Verified != expected || result.Disk.Logical == 0 || result.Restart < result.Reopen || result.Verify <= 0 || result.Reads.Samples != 8 || result.Commits["spike"].Samples != 3 || result.Commits["small"].Receipts != 9 {
				test.Fatalf("bad report: %+v", result)
			}
			if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
				test.Fatalf("leftover worker files %v: %v", entries, err)
			}
		})
	}
}

func TestInboxesAndCheckpoint(test *testing.T) {
	rows := []row{
		{ID: 2, Owner: "a", RuleID: "r2", Symbol: symbol, Triggered: 4, Detected: 10, Amount: 2, Details: []byte{0, '\n', '\t', 255}},
		{ID: 1, Owner: "a", RuleID: "r1", Symbol: symbol, Triggered: 4, Detected: 10, Amount: 1, Details: []byte("first")},
		{ID: 3, Owner: "a1", RuleID: "r3", Symbol: symbol, Triggered: 4, Detected: 10, Amount: 1, Details: []byte("other")},
		{ID: 4, Owner: "a", RuleID: "r4", Symbol: symbol, Triggered: 2, Detected: 5, Amount: 1, Details: []byte("earlier")},
	}
	want := []row{rows[3], rows[1], rows[0], rows[2]}
	for _, kind := range engines {
		test.Run(kind, func(test *testing.T) {
			db, err := openStore(kind, test.TempDir(), true)
			if err != nil {
				test.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			for index, group := range [][]row{rows[:2], rows[2:]} {
				body := []byte{byte(index), 0, 'x'}
				if err := db.commit(prebuild(group, body)); err != nil {
					test.Fatal(err)
				}
				if got, err := db.checkpoint(); err != nil || !slices.Equal(got, body) {
					test.Fatalf("snapshot %d: %x %v", index, got, err)
				}
			}
			var inbox []row
			err = db.scan("a", func(item row) error { inbox = append(inbox, item); return nil })
			if err != nil || !reflect.DeepEqual(inbox, want[:3]) {
				test.Fatalf("owner or order mismatch: %v %v", inbox, err)
			}
			body := []byte{1, 0, 'x'}
			check := func(items []row, snapshot []byte, valid bool) {
				test.Helper()
				digest := newDigest(snapshot)
				for _, item := range items {
					if err := digest.add(item); err != nil {
						test.Fatal(err)
					}
				}
				if err := verify(db, body, digest.sum()); (err == nil) != valid {
					test.Fatalf("verification valid=%t: %v", valid, err)
				}
			}
			check(want, body, true)
			check(want[1:], body, false)
			check(append(slices.Clone(want), want[0]), body, false)
			check(want, []byte("stale"), false)
			changed := slices.Clone(want)
			changed[2].Details = []byte{0, '\n', '\t', 254}
			check(changed, body, false)
			changed[2] = want[2]
			changed[2].Amount--
			changed[0].Amount++
			check(changed, body, false)
		})
	}
}

func TestSQLiteAtomicSnapshot(test *testing.T) {
	db, err := openSQLite(filepath.Join(test.TempDir(), "alerts.sqlite"))
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TRIGGER reject BEFORE INSERT ON snapshots BEGIN SELECT RAISE(ABORT, 'no'); END`); err != nil {
		test.Fatal(err)
	}
	if err := db.commit(prebuild([]row{{ID: 1, Amount: 1, Details: []byte{1}}}, []byte("fail"))); err == nil {
		test.Fatal("checkpoint unexpectedly committed")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM alerts`).Scan(&count); err != nil || count != 0 {
		test.Fatalf("partial write: %d %v", count, err)
	}
}

func TestNearestRank(test *testing.T) {
	var samples []time.Duration
	for index := range 20 {
		samples = append(samples, time.Duration(20-index)*time.Millisecond)
	}
	if got := summarize(samples); got != (timings{20, 10, 19, 20, 210}) {
		test.Fatal(got)
	}
}
