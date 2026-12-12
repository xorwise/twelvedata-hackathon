# Closed-candle indicators

`Parse(json.RawMessage) (Spec, error)` takes the **inner** operand, for example
`{"name":"macd","interval":"5min","output":"macd_signal"}`. `Spec.Key` identifies a
calculation **within one symbol**: endpoint, interval, output and sorted,
URL-escaped REST parameters, including defaults. Intern by `(symbol, Key)`.
`Spec.Params` excludes the endpoint, interval and output selector; treat it as
immutable. The package does no I/O.

For `1min`, `5min` and `1h`, call `New(spec)` and feed `Push(close)` exactly once
per closed candle, oldest first. The caller handles timestamps, missing bars,
open candles and duplicate prevention. `Value() (float64, bool)` returns `(0,
false)` until ready. A single owner must serialize mutations. `Clone()` copies
all mutable data. `json.Unmarshal` into a zero `State` restores a trusted
`json.Marshal` snapshot, including a partial seed, without reinitialization.

`1day` uses REST, not the stream kernel. The parser accepts additional endpoint
identifiers and scalar parameters without a network lookup. Use `Spec.Name` as
one path segment, encode `Params` as query values, and read `Spec.Output` from
each returned row. The engine owns credentials, instrument, time range and
response formatting. For endpoints outside the six below, the default is the
endpoint name unless `outputColumns` specifies a different column. Select a
column explicitly when needed. The column list follows the provider's
`/technical_indicators` catalog, checked against actual REST `values` (notably,
`stochrsi` returns `k` and `d`). Unknown columns fail at compilation, before I/O.

## Numerical contract

The first result counts closed candles from an empty state, **not** from an
extra lookback before the first close. Stream inputs use `series_type=close`.
Periods are integers from 1 through 800. `n` denotes `time_period`.

| Endpoint | Default parameters | First result | Output and calculation |
| --- | --- | --- | --- |
| [SMA](https://twelvedata.com/docs/overlap-studies/sma) | `n=9` | `n` | `sma`: arithmetic mean of the last `n` closes. |
| [EMA](https://twelvedata.com/docs/overlap-studies/ema) | `n=9` | `n` | `ema`: seed with SMA, then blend each new close with weight `2/(n+1)`. |
| [RSI](https://twelvedata.com/docs/momentum-indicators/rsi) | `n=14` | `n+1` | `rsi`: average the first `n` gains and losses separately. Continue with Wilder weight `1/n`; return `100 × gain / (gain + loss)`. No gains gives 0, including flat prices; gains without losses give 100. |
| [ROC](https://twelvedata.com/docs/momentum-indicators/roc) | `n=9` | `n+1` | `roc`: `100 × (close − base) / base`, where `base` is `n` bars back. A zero base gives 0. |
| [MACD](https://twelvedata.com/docs/momentum-indicators/macd) | `fast_period=12`, `slow_period=26`, `signal_period=9` | `slow + signal − 1` | `macd` (default): fast EMA minus slow EMA. `macd_signal`: EMA of the line. `macd_hist`: line minus signal. All three become available together. |
| [Bollinger bands](https://twelvedata.com/docs/overlap-studies/bbands) | `n=20`, `sd=2`, `ma_type=SMA` | `n` for SMA | `middle_band`: selected moving average. `upper_band` (default) and `lower_band` add or subtract `sd` times the **population** standard deviation of the last `n` closes about their arithmetic mean. `sd` ranges from 0.001 to 50. |

For MACD, `fast_period` must be smaller than `slow_period`. Both EMA seeds end
on the `slow_period`-th close, so the fast seed uses the **last** `fast_period`
prices of that prefix. The signal seed averages the first `signal_period` lines.

Band averages start after `n` closes for SMA, EMA, WMA and TRIMA. DEMA, TEMA and
T3MA need `1 + depth × (n − 1)` closes for depths 2, 3 and 6; T3MA uses a 0.7
volume factor. KAMA needs `n+1` closes and uses the 2/30 smoothing bounds. MAMA
uses the phase-adaptive 0.5/0.05 bounds and needs `max(n, 33)` closes. A one-bar
band always returns the close. All widths use the original prices, not the
moving average series.

On create, replay and compare, `indicator.output` must be an exact, case-sensitive
REST column from the table. Omit it for the first column. The alternative
`indicator.field` selector follows the same rule and both must agree if present.
For example, use `macd_signal`, not `signal`; `middle_band`, not `value`; and
`rsi`, not `value`. Invalid selectors return HTTP 400 before any rule is saved.
`EVAL:` symbols can share a stream rule with live instruments, but have no daily
or news source: a new rule with `1day`, a fundamental field, daily mode or news
must use only non-`EVAL:` symbols.

`Parse` still understands legacy aliases for internal use and restoring saved
rules. `Spec.ValidateSelectors` checks submissions against the parsed column.
`rule.Compile` validates submissions; the engine's shared `rule.Compiler` also
handles restore, so the HTTP create handler marks new rules with `ForSubmission`.
Parameter aliases such as `period` for `time_period`, `fast`/`slow`/`signal` for
MACD periods and `stddev` for `sd` are independent of output selection.

## History, precision and cost

`Spec.Warmup` requests closed history to reduce seed bias. It does not delay a
cold stream. Finite windows request exactly what they need; EMA requests `10n`,
RSI `15n+1`, MACD `10 × (slow + signal)`, cascaded band averages `15n`, KAMA
`n+3000`, MAMA `max(n,400)`. All requests cap at 4,999 closed bars, leaving one
slot for a possible open bar. Never push the open bar into history.

`Push` and `Value` take constant time and allocate nothing, including while
seeding. EMA, RSI and MACD retain only scalar state. SMA, ROC and bands retain
one ring of `n` prices; band filters have fixed depth. Cloning and encoding cost
O(state size). Two-part sums retain rounding residuals. Products round explicitly
before `math.FMA` recovers the residual, so compiler fusion cannot double-count
it. Band variance evaluates `Σx² − μΣx − μ(Σx − nμ)` with compensated terms and
clamps negative roundoff to zero. Values are not rounded to REST display precision.
`Push` ignores nonfinite inputs and magnitudes above `1e150` to keep moments
serializable. An overflowing output is unavailable, not a JSON infinity.

The Twelve Data links specify the public parameters and output columns. For
initialization, edge cases and auxiliary averages the implementation follows
the conventions of TA-Lib's [EMA](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_EMA.c),
[RSI](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_RSI.c),
[ROC](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_ROC.c),
[MACD](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_MACD.c),
[BBANDS](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_BBANDS.c)
and [moving averages](https://github.com/TA-Lib/ta-lib/blob/v0.6.4/src/ta_func/ta_MA.c).
These are calculation references, not a claim about the provider's internals.
Offline tests cover independent vectors, stress transitions, large-price
precision, restart and clone isolation. No live-feed parity measurement is
implied; recursive results depend on the exact history supplied.
