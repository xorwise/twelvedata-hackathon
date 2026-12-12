package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

func TestLargeStudyFanoutRejectedBeforePersistence(test *testing.T) {
	fixture := newEngineFixture(test)
	symbols := make([]string, 20000)
	for index := range symbols {
		symbols[index] = fmt.Sprintf("EVAL:%d", index)
	}
	_, err := fixture.Create("large", rule.Rule{Name: "test", Symbols: symbols, Condition: json.RawMessage(smaAtLeast("1min", 800, 1))})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "indicator capacity") {
		test.Fatalf("expected a bounded window budget, got %v", err)
	}
	fixture.open()
	if fixture.used != (usage{}) || fixture.Stats() != (Stats{}) {
		test.Fatal("rejected capacity was persisted")
	}
}

func TestOnlyUniqueActiveStudiesReserveCapacity(test *testing.T) {
	fixture := newEngineFixture(test)
	first := fixture.subscribe("first", smaAtLeast("1min", 800, 10), "EVAL:A", "EVAL:B")
	second := fixture.subscribe("second", smaAtLeast("1min", 800, 12), "EVAL:A")
	want := fixture.used
	if want.slots != 1600 || want.bindings != 3 || want.studies != 2 || want.books != 2 || want.groups != 3 {
		test.Fatalf("incorrect deduplication: %+v", want)
	}
	fixture.open()
	if fixture.used != want {
		test.Fatalf("capacity changed on restore: %+v", fixture.used)
	}
	fixture.used.slots = maxStudySlots
	third := fixture.subscribe("third", smaAtLeast("1min", 800, 12), "EVAL:A")
	if _, err := fixture.Create("other", rule.Rule{Name: "extra", Symbols: []string{"EVAL:C"}, Condition: first.Plan.Rule.Condition}); !errors.Is(err, ErrInvalid) {
		test.Fatal("aggregate capacity not enforced")
	}
	fixture.used.slots = want.slots
	fixture.must(fixture.Delete(third.User, third.Plan.Rule.ID))
	fixture.reject("DELETE ON rules", func() error { return fixture.Delete(first.User, first.Plan.Rule.ID) })
	if fixture.used != want {
		test.Fatal("failed delete released resources")
	}
	fixture.must(fixture.Delete(first.User, first.Plan.Rule.ID))
	if fixture.used.slots != 800 || fixture.used.groups != 1 || fixture.used.books != 1 {
		test.Fatalf("lost shared reservation: %+v", fixture.used)
	}
	fixture.must(fixture.Delete(second.User, second.Plan.Rule.ID))
	if fixture.used != (usage{}) {
		test.Fatalf("leaked capacity: %+v", fixture.used)
	}
}
