package indicator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

type Spec struct {
	Key      string            `json:"key"`
	Name     string            `json:"name"`
	Interval string            `json:"interval"`
	Output   string            `json:"output"`
	Params   map[string]string `json:"params"`
	Warmup   int               `json:"warmup"`
}

var defaults = map[string]map[string]string{
	"sma":    {"series_type": "close", "time_period": "9"},
	"ema":    {"series_type": "close", "time_period": "9"},
	"rsi":    {"series_type": "close", "time_period": "14"},
	"roc":    {"series_type": "close", "time_period": "9"},
	"macd":   {"series_type": "close", "fast_period": "12", "slow_period": "26", "signal_period": "9"},
	"bbands": {"series_type": "close", "time_period": "20", "ma_type": "SMA", "sd": "2"},
}

var outputColumns = map[string][]string{
	"aroon":                        {"aroon_down", "aroon_up"},
	"bbands":                       {"upper_band", "middle_band", "lower_band"},
	"heikinashicandles":            {"heikinhighs", "heikinopens", "heikincloses", "heikinlows"},
	"ht_phasor":                    {"in_phase", "quadrature"},
	"ht_sine":                      {"ht_sine", "ht_leadsine"},
	"ichimoku":                     {"tenkan_sen", "kijun_sen", "senkou_span_a", "senkou_span_b", "chikou_span"},
	"keltner":                      {"upper_line", "middle_line", "lower_line"},
	"kst":                          {"kst", "kst_signal"},
	"macd":                         {"macd", "macd_signal", "macd_hist"},
	"macd_slope":                   {"macd_slope", "macd_signal_slope", "macd_hist_slope"},
	"macdext":                      {"macd", "macd_signal", "macd_hist"},
	"mama":                         {"mama", "fama"},
	"maxindex":                     {"maxidx"},
	"minindex":                     {"minidx"},
	"minmax":                       {"min", "max"},
	"minmaxindex":                  {"minidx", "maxidx"},
	"pivot_points_hl":              {"pivot_point_h", "pivot_point_l"},
	"stoch":                        {"slow_k", "slow_d"},
	"stochf":                       {"fast_k", "fast_d"},
	"stochrsi":                     {"k", "d"},
	"supertrend_heikinashicandles": {"supertrend", "heikinhighs", "heikinopens", "heikincloses", "heikinlows"},
}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func OutputColumns(name string) []string {
	if columns := outputColumns[name]; len(columns) > 0 {
		return slices.Clone(columns)
	}
	return []string{name}
}

func (spec Spec) ValidateSelectors(input map[string]any) error {
	for key, value := range input {
		switch strings.ToLower(key) {
		case "output", "field":
			if value != spec.Output {
				return fmt.Errorf("unknown indicator.%s %q for %s; choose %s", key, value, spec.Name, strings.Join(OutputColumns(spec.Name), ", "))
			}
		}
	}
	return nil
}

func Parse(raw json.RawMessage) (Spec, error) {
	input, err := readObject(raw)
	if err != nil {
		return Spec{}, err
	}
	name, implied := endpoint(strings.ToLower(input["name"]))
	if !identifier.MatchString(name) {
		return Spec{}, fmt.Errorf("indicator.name must be a Twelve Data endpoint name")
	}
	interval := strings.ToLower(input["interval"])
	switch interval {
	case "1min", "5min", "1h":
		if defaults[name] == nil {
			return Spec{}, fmt.Errorf("unsupported stream indicator %q: use sma, ema, rsi, macd, bbands or roc", name)
		}
	case "1day":
	default:
		return Spec{}, fmt.Errorf("unsupported indicator.interval %q: use 1min, 5min, 1h or 1day", interval)
	}
	output, err := selectOutput(name, implied, input["output"], input["field"])
	if err != nil {
		return Spec{}, err
	}
	spec := Spec{Name: name, Interval: interval, Output: output, Params: make(map[string]string)}
	for key, value := range input {
		switch key {
		case "name", "interval", "field", "output":
			continue
		case "apikey", "api_key", "token", "symbol", "figi", "isin", "cusip", "exchange", "mic_code", "country",
			"outputsize", "start_date", "end_date", "date", "timezone", "order", "format", "delimiter", "callback", "include_ohlc", "dp":
			return Spec{}, fmt.Errorf("indicator.%s is controlled by the engine", key)
		}
		if defaults[name] != nil {
			key = parameterAlias(name, key)
			if _, ok := defaults[name][key]; !ok && interval != "1day" {
				return Spec{}, fmt.Errorf("unsupported parameter %q for %s", key, name)
			}
		}
		if _, found := spec.Params[key]; found {
			return Spec{}, fmt.Errorf("duplicate indicator.%s", key)
		}
		spec.Params[key] = value
	}
	for key, value := range defaults[name] {
		if _, found := spec.Params[key]; !found {
			spec.Params[key] = value
		}
	}
	if err := spec.normalize(); err != nil {
		return Spec{}, err
	}
	params := make(url.Values, len(spec.Params))
	for key, value := range spec.Params {
		params.Set(key, value)
	}
	spec.Key = name + "@" + interval + ":" + output + "?" + params.Encode()
	return spec, nil
}

func readObject(raw json.RawMessage) (map[string]string, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') || !json.Valid(raw) {
		return nil, fmt.Errorf("indicator must be a JSON object")
	}
	input := make(map[string]string)
	for decoder.More() {
		keyToken, _ := decoder.Token()
		key := strings.ToLower(keyToken.(string))
		if !identifier.MatchString(key) {
			return nil, fmt.Errorf("invalid indicator parameter name %q", key)
		}
		if _, found := input[key]; found {
			return nil, fmt.Errorf("duplicate indicator.%s", key)
		}
		token, _ := decoder.Token()
		switch value := token.(type) {
		case string:
			if strings.TrimSpace(value) == "" || len(value) > 256 || strings.IndexFunc(value, unicode.IsControl) >= 0 {
				return nil, fmt.Errorf("indicator.%s requires a nonempty string of up to 256 bytes without control characters", key)
			}
			input[key] = strings.TrimSpace(value)
		case json.Number, bool:
			switch key {
			case "name", "interval", "output", "field":
				return nil, fmt.Errorf("indicator.%s must be a string", key)
			}
			if number, ok := value.(json.Number); ok {
				numeric, err := number.Float64()
				if err != nil {
					return nil, fmt.Errorf("indicator.%s requires a finite number", key)
				}
				if strings.ContainsAny(number.String(), ".eE") {
					input[key] = strconv.FormatFloat(numeric, 'f', -1, 64)
				} else {
					input[key] = number.String()
				}
			} else {
				input[key] = strconv.FormatBool(value.(bool))
			}
		default:
			return nil, fmt.Errorf("indicator.%s must be a string, number or boolean", key)
		}
	}
	return input, nil
}

func endpoint(name string) (string, string) {
	switch name {
	case "bollinger_bands", "bollinger", "bb":
		return "bbands", ""
	case "rate_of_change":
		return "roc", ""
	case "macd_signal", "macd_hist", "macd_histogram", "macd_line":
		return "macd", name
	case "upper_band", "middle_band", "lower_band":
		return "bbands", name
	}
	if suffix, ok := strings.CutPrefix(name, "bbands_"); ok && suffix != "" {
		return "bbands", suffix
	}
	if base, suffix, ok := strings.Cut(name, "."); ok && suffix != "" && (base == "macd" || base == "bbands") {
		return base, suffix
	}
	return name, ""
}

func selectOutput(name string, choices ...string) (string, error) {
	selected := ""
	for _, choice := range choices {
		if choice == "" {
			continue
		}
		output := strings.ToLower(choice)
		if !identifier.MatchString(output) {
			return "", fmt.Errorf("invalid indicator.output %q", choice)
		}
		switch name {
		case "macd":
			switch output {
			case "macd", "value", "line", "macd_line":
				output = "macd"
			case "macd_signal", "signal", "signal_line":
				output = "macd_signal"
			case "macd_hist", "macd_histogram", "hist", "histogram":
				output = "macd_hist"
			}
		case "bbands":
			switch strings.TrimPrefix(output, "bbands_") {
			case "upper_band", "upper", "upperband":
				output = "upper_band"
			case "middle_band", "middle", "middleband", "mid", "basis", "value", "bbands":
				output = "middle_band"
			case "lower_band", "lower", "lowerband":
				output = "lower_band"
			}
		case "sma", "ema", "rsi", "roc":
			if output == "value" {
				output = name
			}
		}
		if selected != "" && selected != output {
			return "", fmt.Errorf("conflicting indicator output selectors")
		}
		selected = output
	}
	columns := OutputColumns(name)
	if selected == "" {
		return columns[0], nil
	}
	if !slices.Contains(columns, selected) {
		return "", fmt.Errorf("unknown %s output %q; choose %s", name, selected, strings.Join(columns, ", "))
	}
	return selected, nil
}

func parameterAlias(name, key string) string {
	if name == "macd" {
		switch key {
		case "fast", "fastperiod":
			return "fast_period"
		case "slow", "slowperiod":
			return "slow_period"
		case "signal", "signalperiod":
			return "signal_period"
		}
	}
	if name == "bbands" {
		switch key {
		case "stddev", "std_dev", "stdev", "deviation", "std_dev_multiplier":
			return "sd"
		case "matype":
			return "ma_type"
		}
	}
	if key == "period" || key == "timeperiod" || key == "length" {
		return "time_period"
	}
	return key
}

func (spec *Spec) normalize() error {
	for key, value := range spec.Params {
		switch key {
		case "time_period", "fast_period", "slow_period", "signal_period":
			period, err := strconv.Atoi(value)
			if err != nil || period < 1 || period > 800 {
				return fmt.Errorf("indicator.%s must be an integer from 1 to 800", key)
			}
			spec.Params[key] = strconv.Itoa(period)
		case "series_type":
			series := strings.ToLower(value)
			if spec.Interval != "1day" && series != "close" {
				return fmt.Errorf("stream indicator.series_type must be close")
			}
			if defaults[spec.Name] != nil && series != "close" && series != "open" && series != "high" && series != "low" && series != "volume" {
				return fmt.Errorf("indicator.series_type must be close, open, high, low or volume")
			}
			spec.Params[key] = series
		case "sd":
			if spec.Name == "bbands" {
				width, err := strconv.ParseFloat(value, 64)
				if err != nil || math.IsNaN(width) || width < 0.001 || width > 50 || strings.ContainsAny(value, "xX_") {
					return fmt.Errorf("bbands sd must be a number from 0.001 to 50")
				}
				spec.Params[key] = strconv.FormatFloat(width, 'f', -1, 64)
			}
		case "ma_type":
			kind := strings.ToUpper(value)
			if spec.Name == "bbands" {
				switch kind {
				case "SMA", "EMA", "WMA", "DEMA", "TEMA", "TRIMA", "KAMA", "MAMA", "T3MA":
				case "T3":
					kind = "T3MA"
				default:
					return fmt.Errorf("invalid bbands ma_type %q", value)
				}
			}
			spec.Params[key] = kind
		}
	}
	period := spec.period("time_period")
	switch spec.Name {
	case "sma", "bbands":
		spec.Warmup = period
		switch spec.Params["ma_type"] {
		case "EMA":
			spec.Warmup = 10 * period
		case "DEMA", "TEMA", "T3MA":
			spec.Warmup = 15 * period
		case "KAMA":
			spec.Warmup = period + 3000
		case "MAMA":
			spec.Warmup = max(period, 400)
		}
	case "ema":
		spec.Warmup = 10 * period
	case "rsi":
		spec.Warmup = 15*period + 1
	case "roc":
		spec.Warmup = period + 1
	case "macd":
		if spec.period("fast_period") >= spec.period("slow_period") {
			return fmt.Errorf("macd fast_period must be less than slow_period")
		}
		spec.Warmup = 10 * (spec.period("slow_period") + spec.period("signal_period"))
	}
	spec.Warmup = min(spec.Warmup, 4999)
	return nil
}

func (spec Spec) period(key string) int {
	period, _ := strconv.Atoi(spec.Params[key])
	return period
}
