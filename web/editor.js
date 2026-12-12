import { fields, find, html, icon, indicatorOutput, mode, modes, operators, options, render, sheet, summary } from "./ui.js";

const indicators = { sma: "SMA", ema: "EMA", rsi: "RSI", roc: "ROC", macd: "MACD", bbands: "Bollinger bands" };
const intervals = { "1min": "1 min", "5min": "5 min", "1h": "1 hour" };
const outputs = {
  macd: { macd: "MACD line", macd_signal: "Signal line", macd_hist: "Histogram" },
  bbands: { upper_band: "Upper band", middle_band: "Middle band", lower_band: "Lower band" },
};
const earnings = "earnings.earnings.0.surprise_prc";
const basic = { left: { price: {} }, op: "gt", right: { value: "" } };

export const demoRule = { icon: "level", label: "Price level", hint: "BTC/USD above 100", name: "Demo breakout", symbols: ["BTC/USD"], condition: { ...basic, right: { value: 100 } } };

export const templates = [
  { icon: "level", label: "Price level", hint: "Price above a target", name: "Bitcoin breakout", symbols: ["BTC/USD"], condition: { ...basic, right: { value: 67500 } } },
  { icon: "average", label: "Moving average", hint: "Price crosses above SMA 20", name: "Moving average crossover", symbols: ["EUR/USD"], condition: { ...basic, op: "crosses_above", right: { indicator: { name: "sma", time_period: 20, interval: "5min" } } } },
  { icon: "rsi", label: "Low RSI", hint: "RSI below 30", name: "Low RSI", symbols: ["ETH/USD"], condition: { left: { indicator: { name: "rsi", time_period: 14, interval: "5min" } }, op: "lt", right: { value: 30 } } },
  { icon: "report", label: "Earnings surprise", hint: "Earnings beat by over 10%", name: "Earnings surprise", symbols: ["AAPL", "MSFT"], condition: { left: { field: earnings }, op: "gt", right: { value: 10 } } },
  { icon: "news", label: "Company news", hint: "New articles for a symbol", name: "Company news", symbols: ["AAPL"], condition: { news: {} } },
];

function indicatorFields(indicator, daily, side) {
  const { name, interval, output, field, ...parameters } = indicator;
  const selected = indicatorOutput({ name, output, field });
  const columns = outputs[name];
  const choices = columns && !Object.hasOwn(columns, selected) ? { ...columns, [selected]: selected } : columns;
  const custom = !Object.hasOwn(indicators, name);
  const known = name === "macd" ? { fast_period: 12, slow_period: 26, signal_period: 9 }
    : custom ? {} : { time_period: name === "rsi" ? 14 : name === "bbands" ? 20 : 9 };
  const extra = Object.entries(parameters).filter(([key]) => !Object.hasOwn(known, key));
  return html`
    <label>${side} indicator<select class="indicator-name">${options({ ...indicators, custom: "Other (daily)" }, custom ? "custom" : name)}</select></label>
    <label>Interval<select class="interval">${options(daily ? { "1day": "1 day" } : intervals, interval)}</select></label>
    ${Object.entries(known).map(([key, fallback]) => html`<label>${key === "time_period" ? "Period" : key[0].toUpperCase() + key.slice(1).split("_")[0]}<input data-param="${key}" type="number" min="1" max="800" required value="${parameters[key] ?? fallback}"></label>`)}
    ${choices ? html`<label>Output<select class="output">${options(choices, selected)}</select></label>` : ""}
    ${custom ? html`<label>Endpoint<input class="endpoint" required placeholder="adx" value="${name}"></label><label>Output<input class="output" placeholder="Default" value="${selected}"></label>` : ""}
    <details class="params" ${extra.length ? "open" : ""}><summary>Other parameters</summary>
      <label>One per line, as name=value<textarea rows="2" class="extra" placeholder="series_type=close">${extra.map(([key, value]) => `${key}=${value}`).join("\n")}</textarea></label>
    </details>`;
}

function operandFields(operand, daily, side) {
  const label = side === "left" ? "Left" : "Right";
  if (operand.indicator) return indicatorFields(operand.indicator, daily, label);
  if (Object.hasOwn(operand, "field")) return html`<label>${label} field path<input class="field" required list="field-paths" placeholder="${earnings}" value="${operand.field}"></label>`;
  if (operand.price) return html``;
  return html`<input class="value" aria-label="Constant value" required type="number" step="any" placeholder="Enter value" value="${operand.value}">`;
}

function operandInput(side, operand, daily) {
  const kind = Object.keys(operand)[0];
  return html`<div class="operand ${side}" data-kind="${kind}">
    <select class="kind" aria-label="${side} operand">${options({ price: "Price", value: "Value", indicator: "Indicator", field: "Field (daily)" }, kind)}</select>
    <div class="operand-fields">${operandFields(operand, daily, side)}</div></div>`;
}

function removeButton(item) {
  return html`<button class="plain square remove" type="button" title="Remove ${item}" aria-label="Remove ${item}">${icon("close", "small")}</button>`;
}

function comparison(input, daily) {
  return html`<div class="comparison">
    ${operandInput("left", input.left, daily)}
    <select class="operator" aria-label="Comparison">${options(operators, input.op)}</select>
    ${operandInput("right", input.right, daily)}${removeButton("condition")}
  </div>`;
}

function group(input, daily, nested = false) {
  const children = input.all || input.any || [input];
  return html`<div class="group">
    <div class="group-head">
      <select class="junction" aria-label="Combine conditions">${options({ all: "Match all", any: "Match any" }, input.any ? "any" : "all")}</select>
      ${nested ? removeButton("group") : ""}
    </div>
    <div class="children">${children.map(child => child.all || child.any ? group(child, daily, true) : comparison(child, daily))}</div>
    <div class="group-tools">
      <button class="plain compact add-condition" type="button">${icon("plus", "small")}Condition</button>
      <button class="plain compact add-group" type="button">${icon("layers", "small")}Group</button>
    </div>
  </div>`;
}

function readOperand(root) {
  const kind = root.dataset.kind;
  if (kind === "price") return { price: {} };
  if (kind === "field") return { field: find(".field", root).value.trim() };
  if (kind === "value") return { value: find(".value", root).valueAsNumber };
  const name = find(".endpoint", root)?.value.trim().toLowerCase() ?? find(".indicator-name", root).value;
  const indicator = { name, interval: find(".interval", root).value };
  const output = find(".output", root)?.value.trim();
  if (output) indicator.output = output;
  for (const input of root.querySelectorAll("[data-param]")) indicator[input.dataset.param] = input.valueAsNumber;
  for (const line of find(".extra", root).value.split("\n")) {
    if (!line.trim()) continue;
    const parts = line.trim().match(/^([a-z][a-z0-9_]*)\s*=\s*(.+)$/i);
    if (!parts || Object.hasOwn(indicator, parts[1])) throw new Error("Use one unique name=value per line in Other parameters.");
    indicator[parts[1]] = parts[2].trim();
  }
  return { indicator };
}

function readGroup(root) {
  const items = Array.from(find(".children", root).children, child => {
    if (child.matches(".group")) return readGroup(child);
    return { left: readOperand(find(".left", child)), op: find(".operator", child).value, right: readOperand(find(".right", child)) };
  });
  return items.length === 1 ? items[0] : { [find(".junction", root).value]: items };
}

function readPrices(text) {
  const prices = text.split(/[\s,;]+/).filter(Boolean).map(Number);
  if (prices.length < 2 || prices.length > 4096 || prices.some(price => !Number.isFinite(price) || price <= 0)) {
    throw new Error("Enter 2 to 4,096 positive prices, separated by spaces or commas. Use a period for decimals.");
  }
  return prices;
}

export function editRule({ initial = {}, prices, compare, market, submit }) {
  const replay = Boolean(prices || compare);
  const currentMode = mode(initial);
  const condition = initial.condition?.news ? basic : initial.condition || basic;
  const action = compare ? "Compare alerts" : replay ? "Run replay" : "Create rule";
  const dialog = sheet(compare ? "What if?" : replay ? "Edit replay" : "New rule", html`
    <form class="editor">
      <div class="sheet-body">
        ${compare ? html`<input type="hidden" name="title" value="${initial.name}">
          <input type="hidden" name="symbols" value="${initial.symbols[0]}">
          <p>Test a different condition on ${compare} recorded ${compare === 1 ? "tick" : "ticks"} of <strong>${initial.symbols[0]}</strong>. Your saved rule and alert history stay unchanged.</p>` : html`
        <label>Rule name<input name="title" autofocus maxlength="256" required placeholder="e.g. Morning breakout" value="${initial.name}"></label>
        <label>${replay ? "Symbol" : "Symbols"}<input name="symbols" required autocapitalize="characters" spellcheck="false" placeholder="${replay ? "BTC/USD" : "BTC/USD, EUR/USD, AAPL"}" value="${initial.symbols?.join(", ")}">
          ${replay ? "" : html`<span class="note">Separate symbols with commas or spaces.</span>`}
        </label>
        ${replay ? html`<label>Synthetic prices<textarea name="prices" required rows="3" spellcheck="false">${prices.join(", ")}</textarea>
          <span class="note">One tick per minute, starting at 09:00 UTC. No alerts go to your history.</span></label>` : html`
          <fieldset class="mode"><legend>Evaluate on</legend>
            ${Object.entries(modes).map(([key, label]) => html`<label><input type="radio" name="mode" value="${key}" ${key === currentMode ? "checked" : ""}><span>${label}</span></label>`)}</fieldset>`}`}
        <p class="note" id="mode-help"></p>
        ${market?.demo ? html`<p class="feed-hint">Demo prices move around 100. Stopping the demo clears saved rules and alerts.</p>` : ""}
        ${market?.mode === "offline" ? html`<p class="feed-hint">Offline. You can save rules, but only EVAL: symbols receive ticks via the API. Start the server with a market key for live prices.</p>` : ""}
        <fieldset class="builder"><legend>Conditions</legend>${group(condition, currentMode === "daily")}</fieldset>
        <datalist id="field-paths">${Object.entries(fields).map(([path, label]) => html`<option value="${path}" label="${label}"></option>`)}</datalist>
        <p class="formula" aria-live="polite"></p>
      </div>
      <footer>
        <p class="error" role="alert" hidden></p>
        <button type="button" class="plain" data-close>Cancel</button><button class="primary" type="submit">${action}</button>
      </footer>
    </form>`, "wide");
  const form = find("form", dialog);
  const builder = find(".builder", form);
  const error = find(".error", form);
  const frequency = () => replay ? "stream" : form.elements.mode.value;
  const read = () => frequency() === "news" ? { news: {} } : readGroup(find(".group", form));
  const disableDaily = () => {
    for (const item of builder.querySelectorAll('option[value="field"], option[value="custom"]')) item.disabled = replay;
  };
  function updateSummary() {
    const formula = find(".formula", form);
    try { formula.textContent = summary(read()); } catch (reason) { formula.textContent = reason.message; }
  }
  function changeMode() {
    const selected = frequency();
    builder.hidden = builder.disabled = selected === "news";
    if (selected !== "news") {
      for (const interval of builder.querySelectorAll(".interval")) {
        if (selected === "daily" && interval.value !== "1day") {
          interval.dataset.stream = interval.value;
          render(interval, html`${options({ "1day": "1 day" }, "1day")}`);
        } else if (selected === "stream" && interval.value === "1day") {
          render(interval, html`${options(intervals, interval.dataset.stream || "5min")}`);
        }
      }
    }
    find("#mode-help", form).textContent = {
      stream: compare ? "Use price or the original indicators with the same settings. You can change thresholds, operators and groups." : "Price updates on every tick. Indicators use closed candles.",
      daily: "Price uses the last closed daily candle. Fields use the latest report.",
      news: "Each new article triggers one alert for its symbol.",
    }[selected];
    updateSummary();
  }
  form.addEventListener("input", () => { error.hidden = true; updateSummary(); });
  form.addEventListener("change", event => {
    const target = event.target;
    if (target.matches("[name=mode]")) {
      if (frequency() === "stream" && find(".field, .endpoint", builder)) {
        form.elements.mode.value = "daily";
        error.hidden = false;
        error.textContent = "Replace daily fields and custom indicators before switching to Stream.";
      }
      changeMode();
      return;
    }
    if (!target.matches(".kind, .indicator-name")) return;
    const operand = target.closest(".operand");
    const kind = find(".kind", operand).value;
    const input = { price: {}, value: "", field: "", indicator: {
      name: target.matches(".kind") ? "sma" : target.value === "custom" ? "" : target.value,
      interval: find(".interval", operand)?.value || "5min",
    } };
    if (kind === "field" || target.value === "custom") form.elements.mode.value = "daily";
    operand.dataset.kind = kind;
    render(find(".operand-fields", operand), operandFields({ [kind]: input[kind] }, frequency() === "daily", operand.matches(".left") ? "left" : "right"));
    disableDaily();
    changeMode();
  });
  builder.addEventListener("click", event => {
    const button = event.target.closest("button");
    if (!button) return;
    const parent = button.closest(".group");
    if (button.matches(".remove")) {
      const item = button.closest(".group-head") ? parent : button.closest(".comparison");
      const collection = item.parentElement;
      item.remove();
      find(".junction", collection.parentElement).focus();
    } else {
      const list = find(".children", parent);
      const daily = frequency() === "daily";
      const next = button.matches(".add-group") ? group({ all: [basic, basic] }, daily, true) : comparison(basic, daily);
      list.insertAdjacentHTML("beforeend", next.source);
      disableDaily();
      find("select", list.lastElementChild).focus();
    }
    updateSummary();
  });
  form.addEventListener("submit", async event => {
    event.preventDefault();
    const save = find('[type="submit"]', form);
    if (save.disabled) return;
    error.hidden = true;
    try {
      const entries = form.elements.symbols.value.trim().split(/[\s,;]+/).filter(Boolean);
      const symbols = [...new Set(entries.map(symbol => symbol.startsWith("EVAL:") ? symbol : symbol.toUpperCase()))];
      if (!symbols.length || (replay && symbols.length !== 1)) throw new Error(replay ? "Choose one symbol for this replay." : "Enter at least one symbol.");
      if (frequency() !== "stream" && symbols.some(symbol => symbol.startsWith("EVAL:"))) throw new Error("EVAL: symbols only receive stream ticks. Choose Stream or use a market symbol.");
      const rule = { name: form.elements.title.value.trim(), symbols, condition: read() };
      if (!rule.name) throw new Error("Enter a name for this rule.");
      if (frequency() === "daily") rule.mode = "daily";
      const series = prices ? readPrices(form.elements.prices.value) : undefined;
      save.disabled = true;
      save.textContent = replay ? "Evaluating…" : "Creating…";
      dialog.setAttribute("aria-busy", "true");
      await submit(rule, series);
      dialog.close();
    } catch (reason) {
      error.hidden = false;
      error.textContent = reason.message;
    } finally {
      dialog.removeAttribute("aria-busy");
      save.disabled = false;
      save.textContent = action;
    }
  });
  disableDaily();
  changeMode();
}
