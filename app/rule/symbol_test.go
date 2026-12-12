package rule

import (
	"regexp"
	"strings"
	"testing"
)

func TestSymbolAlphabet(test *testing.T) {
	pattern := regexp.MustCompile(`^[[:alnum:]^$@][[:alnum:]^$@./:_+~=-]{0,95}$`)
	check := func(symbol string) {
		test.Helper()
		if ValidSymbol(symbol) != (symbol != "EVAL:" && pattern.MatchString(symbol)) {
			test.Fatalf("unexpected symbol validation: %q", symbol)
		}
	}
	for value := range 256 {
		letter := string([]byte{byte(value)})
		check(letter)
		check("EVAL:" + letter)
	}
	for _, symbol := range []string{"", "EVAL:", "Å", "α/β", "BTC/USD", strings.Repeat("B", 96), strings.Repeat("C", 97)} {
		check(symbol)
	}
}

func BenchmarkValidSymbol(bench *testing.B) {
	for bench.Loop() {
		if !ValidSymbol("EVAL:FUTURE01") {
			bench.Fatal("unexpected rejection")
		}
	}
}
