package repository

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestInboxCapturesOneHighWaterWithoutPinningReader(test *testing.T) {
	path := filepath.Join(test.TempDir(), "alerts?room=1.db")
	file, err := Open(path, 1)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if second, err := Open(path, 1); err == nil {
		_ = second.Close()
		test.Fatal("same file accepted two writers")
	}
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	stamp := time.Unix(100, 13).UTC()
	insert := func(count int) {
		write, err := Begin(file.DB)
		if err != nil {
			test.Fatal(err)
		}
		defer write.Cancel()
		for pos := range count {
			value := rule.Values{Name: strings.Repeat("q", 5000), Price: float64(pos)}
			if err := write.Notify("owner", "r", "EVAL:A", stamp, stamp, value); err != nil {
				test.Fatal(err)
			}
		}
		if err := write.Commit(); err != nil {
			test.Fatal(err)
		}
	}
	insert(540)
	count := 0
	err = Inbox(test.Context(), file.DB, "owner", stamp, 0, func(alert Alert) error {
		count++
		if count == 1 {
			if file.Stats().InUse != 0 {
				test.Fatal("inbox held a SQLite cursor across a potentially blocked write")
			}
			insert(2)
		}
		if alert.ID != fmt.Sprintf("a%d", count) || alert.Detected != stamp {
			test.Fatalf("unexpected page order at %d: %s", count, alert.ID)
		}
		return nil
	})
	if err != nil || count != 540 {
		test.Fatalf("snapshot size %d: %v", count, err)
	}
	count = 0
	err = Inbox(test.Context(), file.DB, "owner", stamp, 333, func(alert Alert) error {
		count++
		if alert.ID != fmt.Sprintf("a%d", 542-333+count) {
			test.Fatalf("unexpected latest subset: %s", alert.ID)
		}
		return nil
	})
	if err != nil || count != 333 {
		test.Fatalf("subset size %d: %v", count, err)
	}
	if err := Inbox(test.Context(), file.DB, "owner", stamp, 1, func(Alert) error { return context.Canceled }); !errors.Is(err, context.Canceled) {
		test.Fatalf("visit cancellation lost: %v", err)
	}
}
