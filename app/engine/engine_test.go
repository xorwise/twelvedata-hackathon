package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const aboveTen = `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`

type engineFixture struct {
	*Engine
	test *testing.T
	path string
	file *repository.File
}

func newEngineFixture(test *testing.T) *engineFixture {
	test.Helper()
	fixture := &engineFixture{test: test, path: filepath.Join(test.TempDir(), "alerts.db")}
	fixture.open()
	test.Cleanup(func() {
		if err := fixture.file.Close(); err != nil {
			test.Error(err)
		}
	})
	return fixture
}

func (fixture *engineFixture) must(err error) {
	fixture.test.Helper()
	if err != nil {
		fixture.test.Fatal(err)
	}
}

func (fixture *engineFixture) open() {
	fixture.test.Helper()
	if fixture.file != nil {
		fixture.must(fixture.file.Close())
	}
	file, err := repository.Open(fixture.path, 8)
	fixture.must(err)
	fixture.file = file
	fixture.Engine, err = New(file.DB)
	fixture.must(err)
}

func (fixture *engineFixture) subscribe(user, condition string, symbols ...string) *Subscription {
	fixture.test.Helper()
	id, err := fixture.Create(user, rule.Rule{Name: user, Symbols: symbols, Condition: json.RawMessage(condition)})
	fixture.must(err)
	return fixture.lookup(user, id)
}

func (fixture *engineFixture) lookup(user, id string) *Subscription {
	fixture.test.Helper()
	sub, err := fixture.Find(user, id)
	fixture.must(err)
	return sub
}

func (fixture *engineFixture) inbox(user string, since time.Time, limit int) []repository.Alert {
	fixture.test.Helper()
	var alerts []repository.Alert
	fixture.must(fixture.Inbox(fixture.test.Context(), user, since, limit, func(alert repository.Alert) error {
		alerts = append(alerts, alert)
		return nil
	}))
	return alerts
}

func (fixture *engineFixture) alerts(user string) []repository.Alert {
	fixture.test.Helper()
	return fixture.inbox(user, time.Unix(0, 0), 0)
}

func (fixture *engineFixture) reject(event string, operation func() error) {
	fixture.test.Helper()
	_, err := fixture.db.Exec(`CREATE TRIGGER reject_write BEFORE ` + event + ` BEGIN SELECT RAISE(ABORT, 'injected failure'); END`)
	fixture.must(err)
	if err := operation(); err == nil || !strings.Contains(err.Error(), "injected failure") {
		fixture.test.Fatalf("expected injected failure on %s, got %v", event, err)
	}
	_, err = fixture.db.Exec(`DROP TRIGGER reject_write`)
	fixture.must(err)
}

func tickAt(symbol string, offset time.Duration, price float64) Tick {
	return Tick{Symbol: symbol, Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(offset), Price: price}
}

func TestRecoverCommittedWAL(test *testing.T) {
	if path := os.Getenv("TEST_ENGINE_WAL_PATH"); path != "" {
		writer := &engineFixture{test: test, path: path}
		writer.open()
		writer.subscribe("owner", aboveTen, "EVAL:A")
		writer.must(writer.Apply(Eval, []Tick{tickAt("EVAL:A", 0, 10), tickAt("EVAL:A", 1, 11)}))
		writer.subscribe("late", aboveTen, "EVAL:A")
		return
	}
	path := filepath.Join(test.TempDir(), "unclean.db")
	binary, err := os.Executable()
	if err != nil {
		test.Fatal(err)
	}
	child := exec.CommandContext(test.Context(), binary, "-test.run=^TestRecoverCommittedWAL$")
	child.Env = append(os.Environ(), "TEST_ENGINE_WAL_PATH="+path)
	if output, err := child.CombinedOutput(); err != nil {
		test.Fatalf("WAL writer: %v: %s", err, output)
	}
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() == 0 {
		test.Fatalf("expected an uncheckpointed WAL after process exit: %v", err)
	}
	fixture := &engineFixture{test: test, path: path}
	fixture.open()
	test.Cleanup(func() { fixture.must(fixture.file.Close()) })
	rows := fixture.alerts("owner")
	if len(rows) != 1 || rows[0].Triggered != tickAt("EVAL:A", 1, 11).Time {
		test.Fatalf("restored alerts: %+v", rows)
	}
	fixture.lookup("owner", rows[0].RuleID)
	if err := fixture.Delete("late", rows[0].RuleID); !errors.Is(err, ErrNotFound) {
		test.Fatalf("cross-user deletion: %v", err)
	}
	fixture.must(fixture.Apply(Eval, []Tick{tickAt("EVAL:A", 1, 11), tickAt("EVAL:A", 2, 10), tickAt("EVAL:A", 3, 12)}))
	all := fixture.alerts("owner")
	if len(all) != 2 || !reflect.DeepEqual(all[:1], rows) || all[1].ID == rows[0].ID || all[1].Triggered != tickAt("EVAL:A", 3, 12).Time {
		test.Fatalf("replay or rearm changed the inbox: %+v", all)
	}
	if got := fixture.alerts("late"); len(got) != 1 || got[0].Triggered != all[1].Triggered {
		test.Fatalf("late subscription: %+v", got)
	}
	if got := fixture.inbox("owner", rows[0].Detected, 0); !reflect.DeepEqual(got, all) {
		test.Fatalf("since must be inclusive and ordered by detection: %+v", got)
	}
	if got := fixture.inbox("owner", rows[0].Detected.Add(time.Nanosecond), 1); !reflect.DeepEqual(got, all[1:]) {
		test.Fatalf("since after first detection: %+v", got)
	}
}

func TestRejectedBatchIsAtomic(test *testing.T) {
	fixture := newEngineFixture(test)
	fixture.subscribe("owner", smaAtLeast("1min", 2, 12), "EVAL:A", "EVAL:B")
	fixture.must(fixture.Apply(Eval, []Tick{
		tickAt("EVAL:A", 0, 8), tickAt("EVAL:B", 0, 8),
		tickAt("EVAL:A", time.Minute, 16), tickAt("EVAL:B", time.Minute, 16),
	}))
	batch := []Tick{tickAt("EVAL:A", 2*time.Minute, 30), tickAt("EVAL:B", 2*time.Minute, 30)}
	before, err := json.Marshal(fixture.states)
	fixture.must(err)
	stats := fixture.Stats()
	for _, event := range []string{"INSERT ON alerts WHEN NEW.symbol='EVAL:B'", "UPDATE ON snapshots WHEN NEW.symbol='EVAL:B'"} {
		fixture.reject(event, func() error { return fixture.Apply(Eval, batch) })
		after, err := json.Marshal(fixture.states)
		fixture.must(err)
		if string(after) != string(before) || fixture.Stats() != stats || len(fixture.alerts("owner")) != 0 {
			test.Fatalf("failed %s leaked state, metrics or alerts", event)
		}
	}
	fixture.open()
	restored, err := json.Marshal(fixture.states)
	fixture.must(err)
	if string(restored) != string(before) {
		test.Fatalf("rollback did not survive reopen: %s", restored)
	}
	fixture.must(fixture.Apply(Eval, batch))
	if got := fixture.alerts("owner"); len(got) != 2 || got[0].Symbol != "EVAL:A" || got[1].Symbol != "EVAL:B" {
		test.Fatalf("retry: %+v", got)
	}
}

func TestOrderingAndSourceValidationAreAtomic(test *testing.T) {
	fixture := newEngineFixture(test)
	fixture.subscribe("owner", aboveTen, "EVAL:A", "EVAL:B")
	fixture.must(fixture.Apply(Eval, []Tick{tickAt("EVAL:A", 10, 10), tickAt("EVAL:B", 5, 10), tickAt("EVAL:idle", 4, 10)}))
	fixture.open()
	for _, invalid := range []Tick{
		tickAt("EVAL:A", 11, 12), tickAt("EVAL:B", 4, 12), tickAt("EVAL:idle", 3, 12),
		tickAt("EVAL:B", 6, 0), tickAt("BTC/USD", 6, 12),
	} {
		err := fixture.Apply(Eval, []Tick{tickAt("EVAL:A", 12, 11), invalid})
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "ticks[1]") {
			test.Fatalf("invalid second tick %+v: %v", invalid, err)
		}
	}
	if err := fixture.Apply(WebSocket, []Tick{tickAt("EVAL:A", 12, 11)}); !errors.Is(err, ErrInvalid) {
		test.Fatalf("WebSocket accepted synthetic tick: %v", err)
	}
	if fixture.Stats().Commits != 0 || len(fixture.alerts("owner")) != 0 {
		test.Fatal("rejected batch committed a prefix")
	}
	fixture.must(fixture.Apply(Eval, []Tick{tickAt("EVAL:A", 10, 11), tickAt("EVAL:B", 6, 11)}))
	if got := fixture.alerts("owner"); len(got) != 2 || got[0].Symbol != "EVAL:A" || got[1].Symbol != "EVAL:B" {
		test.Fatalf("equal timestamps or independent symbol clocks: %+v", got)
	}
}

func TestConcurrentBatchesPublishWholeInboxes(test *testing.T) {
	fixture := newEngineFixture(test)
	fixture.subscribe("owner", aboveTen, "EVAL:A")
	fixture.subscribe("owner", aboveTen, "EVAL:A")
	batch := []Tick{tickAt("EVAL:A", 0, 10), tickAt("EVAL:A", 0, 11), tickAt("EVAL:A", 0, 11)}
	const workers = 12
	start := make(chan struct{})
	var jobs sync.WaitGroup
	for index := range workers {
		jobs.Go(func() {
			<-start
			if err := fixture.Apply(Eval, batch); err != nil {
				test.Error(err)
			}
		})
		jobs.Go(func() {
			<-start
			user := fmt.Sprintf("reader-%d", index)
			id, err := fixture.Create(user, rule.Rule{Name: user, Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(aboveTen)})
			if err != nil {
				test.Error(err)
				return
			}
			count := 0
			err = fixture.Inbox(test.Context(), "owner", time.Unix(0, 0), 0, func(alert repository.Alert) error {
				count++
				return nil
			})
			if err != nil || count%2 != 0 || len(fixture.List("owner")) != 2 || fixture.Stats().Groups != 1 {
				test.Errorf("inconsistent read: %d alerts, %v", count, err)
			}
			if err := fixture.Delete(user, id); err != nil {
				test.Error(err)
			}
		})
	}
	close(start)
	jobs.Wait()
	if stats := fixture.Stats(); stats.Commits != workers || stats.Ticks != workers*3 || stats.Rules != 2 {
		test.Fatalf("lost concurrent update: %+v", stats)
	}
	fixture.open()
	counts := make(map[string]int)
	for _, alert := range fixture.alerts("owner") {
		counts[alert.RuleID]++
	}
	rules := fixture.List("owner")
	if len(rules) != 2 || len(counts) != 2 {
		test.Fatalf("restored %d rules, alert counts %v", len(rules), counts)
	}
	for _, input := range rules {
		if counts[input.ID] != workers {
			test.Errorf("rule %s fired %d times, want %d", input.ID, counts[input.ID], workers)
		}
	}
}
