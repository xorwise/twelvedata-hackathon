export const find = (selector, root = document) => root.querySelector(selector);

const entities = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

class Markup {
  constructor(source) {
    this.source = source;
  }
}

function escape(value) {
  if (value instanceof Markup) return value.source;
  if (Array.isArray(value)) return value.map(escape).join("");
  return String(value ?? "").replace(/[&<>"']/g, character => entities[character]);
}

export function html(parts, ...values) {
  return new Markup(parts.reduce((text, part, index) => text + part + escape(values[index]), ""));
}

export function render(target, markup) {
  const element = typeof target === "string" ? find(target) : target;
  element.innerHTML = markup.source;
}

export function icon(name, size = "") {
  return html`<svg class="icon ${size}" aria-hidden="true"><use href="/static/icons.svg#${name}"/></svg>`;
}

export function options(items, selected) {
  return Object.entries(items).map(([key, label]) => html`<option value="${key}" ${key === selected ? "selected" : ""}>${label}</option>`);
}

let toastTimer;
export function announce(message) {
  clearTimeout(toastTimer);
  find("#toast").textContent = message;
  toastTimer = setTimeout(() => { find("#toast").textContent = ""; }, 4000);
}

let sheetNumber = 0;
export function sheet(title, content, size = "") {
  const dialog = document.createElement("dialog");
  const label = `dialog-${++sheetNumber}`;
  dialog.className = size;
  dialog.setAttribute("aria-labelledby", label);
  render(dialog, html`
    <header class="sheet-title">
      <h2 id="${label}">${title}</h2>
      <button type="button" class="plain square" data-close aria-label="Close">${icon("close")}</button>
    </header>${content}`);
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  dialog.addEventListener("click", event => {
    if (event.target.closest("[data-close]") && !dialog.hasAttribute("aria-busy")) dialog.close();
  });
  dialog.addEventListener("cancel", event => {
    if (dialog.hasAttribute("aria-busy")) event.preventDefault();
  });
  document.body.append(dialog);
  dialog.showModal();
  return dialog;
}

export async function request(url, method, body, timeout) {
  const response = await fetchJSON(url, { method, body, timeout });
  return response.data;
}

export async function fetchJSON(url, { method = "GET", body, timeout = 15000, etag } = {}) {
  const config = { method, cache: "no-store", signal: AbortSignal.timeout(timeout) };
  if (etag) config.headers = { "If-None-Match": etag };
  if (body !== undefined) {
    config.headers = { "Content-Type": "application/json" };
    config.body = JSON.stringify(body);
  }
  let response;
  let text;
  try {
    response = await fetch(url, config);
    if (etag && response.status === 304) return null;
    text = await response.text();
  } catch (error) {
    const note = error.name === "TimeoutError" ? "The engine took too long to respond." : "Could not reach the engine.";
    const mutation = method === "DELETE" || (method === "POST" && url.endsWith("/rules"));
    throw new Error(mutation ? `${note} Check your rules before retrying.` : `${note} Try again.`);
  }
  let result;
  try {
    result = text ? JSON.parse(text) : null;
  } catch {
    throw new Error(`Unexpected response from the engine (${response.status}).`);
  }
  if (!response.ok) throw new Error(result?.error || `Request failed (${response.status}). Try again.`);
  return { data: result, etag: response.headers.get("ETag") };
}

const decimals = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 13 });
export function number(value) {
  return Number.isFinite(value) ? decimals.format(value) : "—";
}

export function timestamp(value, full = false) {
  if (!value) return "—";
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value)) return value;
  const instant = new Date(typeof value === "number" && value < 1e12 ? value * 1000 : value);
  if (Number.isNaN(instant.getTime())) return String(value);
  const iso = instant.toISOString().replace("T", " ");
  if (full) return iso.slice(0, -1) + " UTC";
  const today = new Date().toISOString().slice(0, 10);
  return iso.slice(0, 10) === today ? iso.slice(11, 19) : iso.slice(5, 16);
}

export const operators = {
  gt: "above", gte: "at or above", lt: "below", lte: "at or below",
  crosses_above: "crosses above", crosses_below: "crosses below",
};

export const fields = {
  "earnings.earnings.0.surprise_prc": "Latest earnings surprise (%)",
  "statistics.valuations_metrics.trailing_pe": "Trailing P/E",
  "income_statement.income_statement.0.sales": "Latest reported sales",
};

const outputNames = { macd: "line", macd_signal: "signal", macd_hist: "histogram" };

export function indicatorOutput({ name, output, field }) {
  if (output || field) return output || field;
  if (name.toLowerCase() === "bbands") return "upper_band";
  if (name.toLowerCase() === "macd") return "macd";
}

export function operandLabel(operand) {
  if (operand?.price) return "Price";
  if (operand?.field) return fields[operand.field] || operand.field;
  if (operand?.indicator) {
    const { name, time_period, interval } = operand.indicator;
    const output = indicatorOutput(operand.indicator);
    return [String(name).toUpperCase(), time_period, outputNames[output] || output?.replaceAll("_", " "), `(${interval})`].filter(Boolean).join(" ");
  }
  return number(operand?.value);
}

export function summary(condition, nested = false) {
  if (condition?.news) return "New article published";
  const children = condition?.all || condition?.any;
  if (children) {
    const joined = children.map(child => summary(child, true)).join(condition.all ? " AND " : " OR ");
    return nested && children.length > 1 ? `(${joined})` : joined;
  }
  if (!condition?.op) return "Condition unavailable";
  return `${operandLabel(condition.left)} ${operators[condition.op] || condition.op} ${operandLabel(condition.right)}`;
}

function daily(condition) {
  const children = condition?.all || condition?.any;
  if (children) return children.some(daily);
  return [condition?.left, condition?.right].some(side => side?.field || side?.indicator?.interval === "1day");
}

export function mode(rule) {
  if (rule.condition?.news) return "news";
  return rule.mode === "daily" || daily(rule.condition) ? "daily" : "stream";
}

export const modes = { stream: "Stream", daily: "Daily close", news: "News" };

function displayLabel(label) {
  if (label === "price") return "Price";
  if (fields[label]) return fields[label];
  if (label && Number.isFinite(Number(label))) return number(Number(label));
  const parsed = label.match(/^([a-z0-9_]+)@([^:]+):([^?]+)\?(.*)$/);
  if (!parsed) return label;
  const [, name, interval, output, query] = parsed;
  const parameters = new URLSearchParams(query);
  const prefix = operandLabel({ indicator: { name, interval, output: output === name ? null : output, time_period: parameters.get("time_period") } });
  parameters.delete("time_period");
  if (parameters.get("series_type") === "close") parameters.delete("series_type");
  const details = [...parameters].map(([key, value]) => `${key.replaceAll("_", " ")} ${value}`).join(", ");
  return details ? `${prefix}, ${details}` : prefix;
}

export function inspect(title, facts, values = {}, watch) {
  const { current, previous, tests, condition, news } = values || {};
  const labels = new Set([...Object.keys(current || {}), ...Object.keys(previous || {})]);
  const link = /^https?:\/\//i.test(news?.url) ? news.url : null;
  const dialog = sheet(title, html`
    <div class="sheet-body">
      ${news ? html`<p class="story">${link ? html`<a href="${link}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer">${news.title || "Open article"}</a>` : news.title}</p>` : ""}
      ${condition ? html`<p class="formula">${summary(condition)}</p>` : ""}
      ${Number.isFinite(previous?.price) && Number.isFinite(current?.price) ? html`<p class="movement">Price moved from ${number(previous.price)} to <strong>${number(current.price)}</strong>.</p>` : ""}
      ${watch ? html`<button id="watch-alert">${icon("level")}Watch recent ticks</button>` : ""}
      <dl class="facts">${Object.entries(facts).map(([key, value]) => html`<div><dt>${key}</dt><dd>${value}</dd></div>`)}</dl>
      ${labels.size ? html`
        <h3>Observations</h3>
        <table class="observations">
          <thead><tr><th>Operand</th><th>Previous</th><th>Current</th></tr></thead>
          <tbody>${[...labels].map(label => html`<tr><th scope="row" title="${label}">${displayLabel(label)}</th><td>${number(previous?.[label])}</td><td>${number(current?.[label])}</td></tr>`)}</tbody>
        </table>` : ""}
      ${tests?.length ? html`<h3>Comparisons</h3>${tests.map(test => html`
        <div class="test"><span>${displayLabel(test.left)} ${operators[test.op] || test.op} ${displayLabel(test.right)}</span>
          <strong class="${test.match ? "positive" : ""}">${test.match ? "True" : "False"}</strong></div>`)}` : ""}
    </div>`);
  find("#watch-alert", dialog)?.addEventListener("click", () => { dialog.close(); watch(); });
}
