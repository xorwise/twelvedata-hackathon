package indicator_test

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

func parse(test testing.TB, raw string) indicator.Spec {
	test.Helper()
	spec, err := indicator.Parse(json.RawMessage(raw))
	if err != nil {
		test.Fatalf("Parse(%s): %v", raw, err)
	}
	return spec
}

func TestCanonicalSpec(test *testing.T) {
	for _, pair := range [][2]string{
		{`{"name":"sma","interval":"1min"}`, `{"interval":"1min","period":9,"name":"SMA","field":"value","series_type":"close"}`},
		{`{"name":"ema","interval":"1h"}`, `{"name":"ema","interval":"1h","time_period":"09"}`},
		{`{"name":"rsi","interval":"1day"}`, `{"name":"rsi","interval":"1day","time_period":14.0,"output":"rsi"}`},
		{`{"name":"roc","interval":"5min"}`, `{"name":"rate_of_change","interval":"5min","length":9}`},
		{`{"name":"macd","interval":"1h"}`, `{"name":"macd.line","interval":"1h","fast":12,"slow":26,"signal":9}`},
		{`{"name":"macd_signal","interval":"5min"}`, `{"name":"macd","interval":"5min","output":"signal"}`},
		{`{"name":"macd.histogram","interval":"5min"}`, `{"name":"macd","interval":"5min","field":"macd_hist"}`},
		{`{"name":"bbands","interval":"1min"}`, `{"name":"bbands.upper","interval":"1min","time_period":20,"ma_type":"sma","sd":"2.0"}`},
		{`{"name":"bbands_upper","interval":"1min"}`, `{"name":"bollinger_bands","interval":"1min","field":"upper_band","stddev":2}`},
		{`{"name":"lower_band","interval":"1min"}`, `{"name":"bbands","interval":"1min","field":"lower","output":"lower_band"}`},
	} {
		first, second := parse(test, pair[0]), parse(test, pair[1])
		if first.Key == "" || first.Key != second.Key || !maps.Equal(first.Params, second.Params) {
			test.Errorf("different identity for equivalent specs: %+v vs %+v", first, second)
		}
	}
	keys := make(map[string]bool)
	for _, raw := range []string{
		`{"name":"bbands","interval":"1min"}`,
		`{"name":"bbands","interval":"1h"}`,
		`{"name":"bbands","interval":"1min","output":"middle"}`,
		`{"name":"bbands","interval":"1min","sd":2.25}`,
		`{"name":"bbands","interval":"1min","ma_type":"EMA"}`,
		`{"name":"bbands","interval":"1min","time_period":13}`,
		`{"name":"sma","interval":"1min","time_period":20}`,
	} {
		key := parse(test, raw).Key
		if keys[key] {
			test.Errorf("unexpected key collision for %s: %s", raw, key)
		}
		keys[key] = true
	}
}

func TestDailyParameters(test *testing.T) {
	spec := parse(test, `{"name":"stoch","interval":"1day","slow_k_period":3,"fast_k_period":14,"slow_d_period":"5","field":"slow_d"}`)
	params := map[string]string{"slow_k_period": "3", "fast_k_period": "14", "slow_d_period": "5"}
	if spec.Output != "slow_d" || !maps.Equal(spec.Params, params) {
		test.Errorf("wrong REST projection: %+v", spec)
	}
	spec = parse(test, `{"name":"future_2","interval":"1day","adjusted":true,"factor":-2.5,"option":"foo&bar=baz"}`)
	if spec.Output != "future_2" || spec.Params["adjusted"] != "true" || spec.Params["factor"] != "-2.5" || !strings.Contains(spec.Key, "foo%26bar%3Dbaz") {
		test.Errorf("did not preserve or safely encode scalar parameters: %+v", spec)
	}
	spec = parse(test, `{"name":"bbands","interval":"1day","series_type":"HIGH","ma_type":"tema","sd":2.5}`)
	if spec.Output != "upper_band" || spec.Params["series_type"] != "high" || spec.Params["ma_type"] != "TEMA" || spec.Params["sd"] != "2.5" {
		test.Errorf("wrong daily band projection: %+v", spec)
	}
	for endpoint, want := range map[string]string{
		"stochrsi": "k", "minmaxindex": "minidx", "ht_phasor": "in_phase",
		"ht_trendmode": "ht_trendmode", "ht_sine": "ht_sine", "macdext": "macd",
	} {
		spec = parse(test, `{"name":"`+endpoint+`","interval":"1day"}`)
		if spec.Output != want {
			test.Errorf("wrong %s default output: got %s, want %s", endpoint, spec.Output, want)
		}
	}
	spec = parse(test, `{"name":"rsi","interval":"1day","adjust":"all","flag":false}`)
	if spec.Params["adjust"] != "all" || spec.Params["flag"] != "false" {
		test.Errorf("expected daily REST options to pass through: %+v", spec)
	}
}

func TestInvalidSpec(test *testing.T) {
	for _, raw := range []string{
		``, `[]`, `null`, `{}`, `{} {}`, `{"name":"sma"}`, `{"interval":"1h"}`,
		`{"name":"sma","interval":"13min"}`, `{"name":"sma","interval":""}`,
		`{"name":"rsi","interval":"1min","time_period":0}`, `{"name":"sma","interval":"1min","time_period":-1}`,
		`{"name":"sma","interval":"1min","time_period":801}`, `{"name":"roc","interval":"1min","time_period":1.2}`,
		`{"name":"ema","interval":"5min","period":true}`, `{"name":"ema","interval":"5min","time_period":3,"period":3}`,
		`{"name":"ema","interval":"5min","period":2,"period":3}`, `{"name":"sma","interval":"1min","series_type":"volume"}`,
		`{"name":"atr","interval":"1min"}`, `{"name":"ema","interval":"1h","window_size":5}`,
		`{"name":"macd","interval":"1min","fast_period":27}`, `{"name":"macd","interval":"5min","signal_period":0}`,
		`{"name":"macd","interval":"1min","output":"wat"}`, `{"name":"macd_signal","interval":"1min","field":"hist"}`,
		`{"name":"bbands","interval":"1h","sd":0.0009}`, `{"name":"bbands","interval":"1h","sd":"NaN"}`,
		`{"name":"bbands","interval":"1h","sd":50.01}`, `{"name":"stoch","interval":"1day","output":"wat"}`,
		`{"name":"adx","interval":"1day","output":"bogus"}`, `{"name":"minmax","interval":"1day","output":"minidx"}`,
		`{"name":"bbands","interval":"1h","ma_type":"unknown"}`, `{"name":"bbands","interval":"1h","field":"bad"}`,
		`{"name":"../foo","interval":"1day"}`, `{"name":"https://invalid","interval":"1day"}`,
		`{"name":"sma","interval":"1day","field":null}`, `{"name":"adx","interval":"1day","output":true}`,
		`{"name":"adx","interval":"1day","output":"x/y"}`, `{"name":"adx","interval":"1day","apiKey":"test"}`,
		`{"name":"adx","interval":"1day","symbol":"X"}`, `{"name":"adx","interval":"1day","outputsize":5000}`,
		`{"name":"adx","interval":"1day","a&b":"x"}`, `{"name":"adx","interval":"1day","data":"x\ny"}`,
		`{"name":"adx","interval":"1day","data":{}}`, `{"name":"adx","interval":"1day","data":[]}`,
		`{"name":"adx","interval":"1day","value":1e9999}`, `{"name":true,"interval":"1day"}`,
	} {
		if _, err := indicator.Parse(json.RawMessage(raw)); err == nil || err.Error() == "" {
			test.Errorf("expected actionable error for %s", raw)
		}
	}
}

func TestWarmupBudget(test *testing.T) {
	for _, check := range []struct {
		raw  string
		want int
	}{
		{`{"name":"sma","interval":"1min"}`, 9},
		{`{"name":"ema","interval":"1min"}`, 90},
		{`{"name":"roc","interval":"1min"}`, 10},
		{`{"name":"rsi","interval":"1min"}`, 211},
		{`{"name":"bbands","interval":"1min"}`, 20},
		{`{"name":"macd","interval":"1min"}`, 350},
		{`{"name":"rsi","interval":"1min","time_period":800}`, 4999},
	} {
		if got := parse(test, check.raw).Warmup; got != check.want {
			test.Errorf("%s: warmup %d, want %d", check.raw, got, check.want)
		}
	}
}
