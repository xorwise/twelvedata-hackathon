package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/indicator"
)

const (
	symbol     = "BTC/USD"
	interval   = "1min"
	dateLayout = "2006-01-02T15:04:05"
	burnIn     = 768
	samples    = 256
	limitPct   = 0.5
	decimals   = 11
	zeroLimit  = 0.5e-11
)

func main() {
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: TWELVE_DATA_API_KEY_FILE=/path/to/key go run ./cmd/parity")
		os.Exit(2)
	}
	key, err := readKey(os.Getenv("TWELVE_DATA_API_KEY_FILE"))
	if err == nil {
		err = check(newClient(key), time.Now(), os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "parity:", err)
		os.Exit(1)
	}
}

func readKey(path string) (string, error) {
	invalid := errors.New("TWELVE_DATA_API_KEY_FILE must point to a readable single-key file")
	file, err := os.Open(path)
	if err != nil {
		return "", invalid
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	key := strings.TrimSpace(string(data))
	if err != nil || len(data) > 4096 || key == "" {
		return "", invalid
	}
	for _, char := range key {
		if char < '!' || char > '~' {
			return "", invalid
		}
	}
	return key, nil
}

type client struct {
	http *http.Client
	key  string
}

func newClient(key string) client {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return client{key: key, http: &http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			Protocols:              protocols,
			DisableKeepAlives:      true,
			MaxResponseHeaderBytes: 64 << 10,
		},
	}}
}

type row map[string]json.RawMessage

func (values row) number(field string) (float64, bool) {
	var number json.Number
	if json.Unmarshal(values[field], &number) != nil {
		return 0, false
	}
	value, err := number.Float64()
	return value, err == nil && !math.IsNaN(value) && math.Abs(value) <= 1e100
}

func (api client) fetch(endpoint string, params map[string]string, end time.Time) ([]row, error) {
	query := url.Values{
		"symbol": {symbol}, "interval": {interval}, "timezone": {"UTC"}, "dp": {strconv.Itoa(decimals)},
		"end_date": {end.Format(dateLayout)}, "outputsize": {strconv.Itoa(burnIn + samples)},
	}
	if endpoint != "time_series" {
		query.Set("include_ohlc", "true")
	}
	for name, value := range params {
		query.Set(name, value)
	}
	req, err := http.NewRequest(http.MethodGet, "https://api.twelvedata.com/"+endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return nil, errors.New("invalid request")
	}
	req.Header.Set("Authorization", "apikey "+api.key)
	req.Header.Set("Accept", "application/json")
	resp, err := api.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: request failed", endpoint)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: HTTP %d", endpoint, resp.StatusCode)
	}
	var result struct {
		Status string
		Meta   struct{ Symbol, Interval string }
		Values []row
	}
	const maxBody = 2 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(body) > maxBody || json.Unmarshal(body, &result) != nil || result.Status != "ok" ||
		result.Meta.Symbol != symbol || result.Meta.Interval != interval || len(result.Values) == 0 {
		return nil, fmt.Errorf("%s: rejected or invalid response", endpoint)
	}
	window := make([]row, burnIn+samples)
	start := end.Truncate(time.Minute).Add(-(burnIn + samples - 1) * time.Minute)
	for _, values := range result.Values {
		var stamp string
		if json.Unmarshal(values["datetime"], &stamp) != nil {
			return nil, fmt.Errorf("%s: missing timestamp", endpoint)
		}
		instant, err := time.Parse(time.DateTime, stamp)
		index := int(instant.Sub(start) / time.Minute)
		if err != nil || instant != instant.Truncate(time.Minute) || index < 0 || index >= len(window) || window[index] != nil {
			return nil, fmt.Errorf("%s: invalid, out-of-window or duplicate timestamp", endpoint)
		}
		window[index] = values
	}
	return window, nil
}

func check(api client, now time.Time, out io.Writer) error {
	end := now.UTC().Truncate(time.Minute).Add(-5*time.Minute - time.Second)
	prices, err := api.fetch("time_series", nil, end)
	if err != nil {
		return err
	}
	closes := make([]float64, len(prices))
	for index, values := range prices {
		price, ok := values.number("close")
		if !ok || price <= 0 {
			return errors.New("time_series: missing or invalid close in the requested window")
		}
		closes[index] = price
	}
	if _, err := fmt.Fprintf(out, "symbol=%s interval=%s end_date=%s UTC dp=%d burn_in=%d samples=%d limit_pct=%g zero_abs_limit=%g\n",
		symbol, interval, end.Format(dateLayout), decimals, burnIn, samples, limitPct, zeroLimit); err != nil {
		return errors.New("cannot write report")
	}
	failed := false
	for _, group := range [][]string{
		{"sma"}, {"ema"}, {"rsi"}, {"roc"},
		{"macd", "macd_signal", "macd_hist"}, {"upper_band", "middle_band", "lower_band"},
	} {
		var reference []row
		for _, name := range group {
			spec, err := indicator.Parse([]byte(fmt.Sprintf(`{"name":%q,"interval":%q}`, name, interval)))
			if err != nil || spec.Warmup > burnIn {
				return errors.New("invalid indicator or insufficient burn-in")
			}
			if reference == nil {
				reference, err = api.fetch(spec.Name, spec.Params, end)
				if err != nil {
					return err
				}
			}
			result := compare(spec, closes, reference)
			matched := len(result.absolute)
			failed = failed || matched != samples || result.over > 0
			if _, err := fmt.Fprintf(out, "%s matched=%d unmatched=%d over_limit=%d zero_ref=%d %s %s\n", spec.Output,
				matched, samples-matched, result.over, matched-len(result.relative), stats("rel_pct", result.relative), stats("abs", result.absolute)); err != nil {
				return errors.New("cannot write report")
			}
		}
	}
	if failed {
		return errors.New("unmatched samples or error above limit")
	}
	return nil
}

type errorsByOutput struct {
	absolute []float64
	relative []float64
	over     int
}

func compare(spec indicator.Spec, closes []float64, reference []row) errorsByOutput {
	state := indicator.New(spec)
	var result errorsByOutput
	for index, price := range closes {
		state.Push(price)
		if index < burnIn {
			continue
		}
		actual, ready := state.Value()
		values := reference[index]
		closePrice, valid := values.number("close")
		expected, ok := values.number(spec.Output)
		if !ready || !valid || closePrice != price || !ok {
			continue
		}
		absolute := math.Abs(actual - expected)
		result.absolute = append(result.absolute, absolute)
		if expected == 0 {
			if absolute > zeroLimit {
				result.over++
			}
			continue
		}
		relative := 100 * absolute / math.Abs(expected)
		result.relative = append(result.relative, relative)
		if relative > limitPct {
			result.over++
		}
	}
	return result
}

func stats(metric string, values []float64) string {
	if len(values) == 0 {
		return fmt.Sprintf("%s_p50=n/a %s_max=n/a", metric, metric)
	}
	slices.Sort(values)
	last := len(values) - 1
	median := (values[last/2] + values[len(values)/2]) / 2
	return fmt.Sprintf("%s_p50=%.9g %s_max=%.9g", metric, median, metric, values[last])
}
