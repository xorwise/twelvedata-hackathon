package repository

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestInboxCancellationStopsBufferedDelivery(test *testing.T) {
	file, err := Open(filepath.Join(test.TempDir(), "cancel.db"), 1)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if err := Init(file.DB); err != nil {
		test.Fatal(err)
	}
	write, err := Begin(file.DB)
	if err != nil {
		test.Fatal(err)
	}
	defer write.Cancel()
	stamp := time.Unix(100, 0).UTC()
	for _, id := range []string{"first", "second"} {
		if err := write.Notify("owner", id, "EVAL:A", stamp, stamp, rule.Values{Price: 42}); err != nil {
			test.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		test.Fatal(err)
	}
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	visited := 0
	err = Inbox(ctx, file.DB, "owner", stamp, 0, func(Alert) error {
		visited++
		cancel()
		return nil
	})
	if visited != 1 || !errors.Is(err, context.Canceled) {
		test.Fatalf("canceled after first alert: delivered %d, error %v", visited, err)
	}
}
