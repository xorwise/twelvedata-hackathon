package engine

import (
	"fmt"
	"testing"
	"time"
)

func TestReadersSeeCommittedSnapshotDuringBlockedWrite(test *testing.T) {
	fixture := newEngineFixture(test)
	const symbol = "EVAL:PIN"
	sub := fixture.subscribe("user", `{"all":[`+aboveTen+`]}`, symbol)
	fixture.must(fixture.Apply(Eval, []Tick{tickAt(symbol, 0, 9)}))
	before := fixture.Stats()
	fixture.file.SetMaxOpenConns(1)
	connection, err := fixture.file.Conn(test.Context())
	fixture.must(err)
	waits := fixture.file.Stats().WaitCount
	written := make(chan error, 1)
	go func() { written <- fixture.Apply(Eval, []Tick{tickAt(symbol, 1, 11)}) }()
	deadline := time.Now().Add(2 * time.Second)
	for fixture.file.Stats().WaitCount == waits {
		if time.Now().After(deadline) {
			_ = connection.Close()
			test.Fatal("writer did not reach database")
		}
		time.Sleep(time.Millisecond)
	}
	read := make(chan error, 1)
	go func() {
		stats := fixture.Stats()
		rules := fixture.List(sub.User)
		trace, err := fixture.Trace(sub.User, sub.Plan.Rule.ID, symbol, 2)
		if err != nil || len(rules) != 1 || stats != before || trace.Observed != 1 || len(trace.Frames) != 1 || trace.Frames[0].Price != 9 {
			read <- fmt.Errorf("partial publication: %v, stats=%+v, trace=%+v", err, stats, trace)
			return
		}
		read <- nil
	}()
	select {
	case err := <-read:
		if err != nil {
			test.Error(err)
		}
	case <-time.After(time.Second):
		test.Error("reader blocked on storage rather than observing previous commit")
	}
	fixture.must(connection.Close())
	fixture.must(<-written)
	if got := fixture.Stats(); got.Ticks != 2 || got.Alerts != 1 {
		test.Fatalf("writer failed to publish: %+v", got)
	}
}
