package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
	"modernc.org/sqlite"
)

type faultConnector struct {
	path string
	mode string
}

func (connector *faultConnector) Driver() driver.Driver { return &sqlite.Driver{} }

func (connector *faultConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := connector.Driver().Open(connector.path)
	if err != nil {
		return nil, err
	}
	return &faultConnection{conn, connector}, nil
}

type faultConnection struct {
	driver.Conn
	fault *faultConnector
}

func (conn *faultConnection) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if conn.fault.mode == "no-probe" {
		return nil, errors.New("commit probe unavailable")
	}
	tx, err := conn.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &faultTransaction{tx, conn.fault}, nil
}

type faultTransaction struct {
	driver.Tx
	fault *faultConnector
}

func (tx *faultTransaction) Commit() error {
	mode := tx.fault.mode
	tx.fault.mode = ""
	if mode == "rolled-back" {
		return errors.Join(tx.Rollback(), errors.New("commit failed"))
	}
	if err := tx.Tx.Commit(); err != nil || mode == "" {
		return err
	}
	if mode == "unknown" {
		tx.fault.mode = "no-probe"
	}
	return errors.New("acknowledgement lost after durable commit")
}

func TestCommitEvidenceDistinguishesLostAcknowledgementFromRollback(test *testing.T) {
	for _, mode := range []string{"committed", "rolled-back", "unknown"} {
		test.Run(mode, func(test *testing.T) {
			connector := &faultConnector{path: filepath.Join(test.TempDir(), "market.db")}
			file := sql.OpenDB(connector)
			file.SetMaxOpenConns(1)
			defer func() { _ = file.Close() }()
			core, err := New(file)
			if err != nil {
				test.Fatal(err)
			}
			sub := rule.Rule{Name: "cross", Symbols: []string{"BAD", "GOOD"}, Condition: []byte(aboveTen)}
			id, err := core.Create("owner", sub)
			if err != nil {
				test.Fatal(err)
			}
			counts := []int{0, 0, 0, 0}
			if err := core.ApplyLive([]Tick{tickAt("GOOD", 0, 9), tickAt("BAD", 0, 9)}, counts[:2]); err != nil {
				test.Fatal(err)
			}
			wave := []Tick{tickAt("BAD", 0, 11), tickAt("GOOD", 0, 11), tickAt("BAD", 0, 9), tickAt("GOOD", 0, 9)}
			connector.mode = mode
			err = core.ApplyLive(wave, counts)
			if mode != "committed" {
				if !errors.Is(err, repository.ErrCommit) || !slices.Equal(counts, []int{0, 0, 0, 0}) || core.Stats().Ticks != 2 || core.Stats().Alerts != 0 {
					test.Fatalf("published uncertain transaction: %v %v %+v", err, counts, core.Stats())
				}
			}
			switch mode {
			case "unknown":
				connector.mode = ""
				select {
				case cause := <-core.Fault():
					if !errors.Is(cause, repository.ErrCommit) {
						test.Fatalf("missing commit error: %v", cause)
					}
				default:
					test.Fatal("missing supervisor notification")
				}
				if core.ApplyLive(wave, counts) == nil || core.Delete("owner", id) == nil {
					test.Fatal("writer reopened with unknown commit outcome")
				}
			case "rolled-back":
				err = core.ApplyLive(wave, counts)
			}
			if mode != "unknown" && (err != nil || !slices.Equal(counts, []int{1, 1, 0, 0}) || core.Stats().Ticks != 6 || core.Stats().Alerts != 2) {
				test.Fatalf("wrong confirmation: %v %v %+v", err, counts, core.Stats())
			}
			restored, err := New(file)
			if err != nil {
				test.Fatal(err)
			}
			var ids []string
			err = restored.Inbox(test.Context(), "owner", time.Time{}, 0, func(alert repository.Alert) error { ids = append(ids, alert.ID); return nil })
			if err != nil || len(ids) != 2 || ids[0] == ids[1] {
				test.Fatalf("wrong durable receipts: %v %v", ids, err)
			}
			for _, symbol := range sub.Symbols {
				trace, err := restored.Trace("owner", id, symbol, 1)
				if err != nil || trace.Observed != 3 {
					test.Fatalf("%s: restored %+v, %v", symbol, trace, err)
				}
			}
		})
	}
}
