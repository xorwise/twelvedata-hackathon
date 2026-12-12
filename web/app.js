import { demoRule, editRule, templates } from "./editor.js";
import { setupReplay } from "./replay.js";
import { announce, fetchJSON, find, html, icon, inspect, mode, modes, number, render, request, sheet, summary, timestamp } from "./ui.js";

const storage = "latch.users";
const recentLimit = 100;
const rulePageSize = 100;
const search = find("#search");
const filter = find("#symbol-filter");
const ruleList = find("#rule-list");
const ruleScroll = find("#rule-scroll");
const rulePages = find("#rule-pages");
const ruleRange = find("#rule-range");
const alertList = find("#alert-list");
const statusButton = find("#status");
let users = [];
let rules;
let alerts;
let versions = {};
let status;
let timer;
let notice;
let revision = 0;
let ruleOffset = 0;

function validUser(value) {
  return typeof value === "string" && value.trim() !== "" && ![".", ".."].includes(value) && !/[\/\\\u0000-\u001f]/.test(value) && new TextEncoder().encode(value).length <= 256;
}

function remember(user) {
  users = [user, ...users.filter(entry => entry !== user)].slice(0, 6);
  try { localStorage.setItem(storage, JSON.stringify(users)); } catch { announce("User ID will only be remembered in this tab."); }
  find("#user-id").textContent = user;
  find("#user").setAttribute("aria-label", `Switch user. Current user: ${user}`);
}

function endpoint(path) {
  return `/users/${encodeURIComponent(users[0])}/${path}`;
}

function view(name) {
  document.body.dataset.view = name;
  for (const button of document.querySelectorAll(".mobile-nav button")) {
    if (button.dataset.view === name) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  }
  if (name !== "replay") replay.stop();
}

function count(key, value) {
  for (const item of document.querySelectorAll(`[data-count="${key}"]`)) item.textContent = number(value);
}

function list(result, key) {
  const items = Array.isArray(result) ? result : result?.[key];
  if (!Array.isArray(items)) throw new Error(`Could not read ${key} from the engine.`);
  return items.reverse();
}

function drawRules(offset = ruleOffset) {
  const query = search.value.trim().toLowerCase();
  const matching = query ? rules.filter(rule => rule.name.toLowerCase().includes(query) || rule.symbols.some(symbol => symbol.toLowerCase().includes(query))) : rules;
  const last = Math.floor((matching.length - 1) / rulePageSize) * rulePageSize;
  ruleOffset = Math.max(0, Math.min(offset, last));
  const page = matching.slice(ruleOffset, ruleOffset + rulePageSize);
  const focused = document.activeElement;
  rulePages.hidden = matching.length <= rulePageSize;
  const range = rulePages.hidden ? "" : `${number(ruleOffset + 1)}–${number(ruleOffset + page.length)} of ${number(matching.length)}`;
  if (ruleRange.textContent !== range) ruleRange.textContent = range;
  find("#first-rules").disabled = find("#prev-rules").disabled = ruleOffset === 0;
  find("#next-rules").disabled = find("#last-rules").disabled = ruleOffset >= last;
  find("#filter").hidden = rules.length < 5 && !query;
  find("#templates").hidden = rules.length !== 0;
  find("#pick-template").hidden = rules.length === 0;
  ruleList.className = "";
  count("rules", rules.length);
  if (!rules.length) {
    if (status?.demo) {
      render(ruleList, html`<div class="empty-rules"><p>Watch BTC/USD move above 100 on the demo feed. The first alert takes a few seconds.</p>
        <button id="try-alert" aria-haspopup="dialog">${icon("bell")}Try a price alert</button></div>`);
      find("#try-alert").addEventListener("click", () => create(demoRule));
      return;
    }
    render(ruleList, html`<div class="empty-rules">No rules yet. Start with a template or <button class="text-action" id="from-scratch">build your own rule</button>.</div>`);
    find("#from-scratch").addEventListener("click", () => create());
    return;
  }
  if (!matching.length) {
    render(ruleList, html`<p class="note">No matching rules. <button class="text-action" id="clear-search">Clear filter</button></p>`);
    find("#clear-search").addEventListener("click", () => { search.value = ""; goToRules(0); search.focus(); });
    return;
  }
  const rows = ruleList.children;
  if (rows.length === page.length && page.every((rule, index) => rows[index].dataset.id === rule.rule_id)) return;
  render(ruleList, html`${page.map(rule => html`
    <button class="plain rule" data-id="${rule.rule_id}" aria-haspopup="dialog">
      <span class="rule-head"><strong>${rule.name}</strong>${icon("right", "small")}</span>
      <span class="description">${summary(rule.condition)}</span>
      <small><span>${rule.symbols.slice(0, 3).join(", ")}${rule.symbols.length > 3 ? ` +${rule.symbols.length - 3}` : ""}</span><span>${modes[mode(rule)]}</span></small>
    </button>`)}`);
  if (rulePages.contains(focused) && (focused.disabled || rulePages.hidden)) ruleList.firstElementChild.focus({ preventScroll: true });
  if (focused.matches(".rule")) {
    const same = [...rows].find(row => row.dataset.id === focused.dataset.id);
    (same || rows[0]).focus();
  }
}

function goToRules(offset) {
  ruleScroll.scrollTop = 0;
  drawRules(offset);
}

function alertName(alert) {
  return alert.values?.name || rules?.find(rule => rule.rule_id === alert.rule_id)?.name || alert.rule_id;
}

function inspectAlert(alert, historical) {
  const facts = { Symbol: alert.symbol, Rule: alertName(alert) };
  if (!alert.values?.news) facts.Price = number(alert.values?.price);
  facts[historical ? "Candle date" : "Triggered"] = timestamp(alert.triggered_at, true);
  if (!historical) {
    facts.Detected = timestamp(alert.detected_at, true);
    facts["Alert ID"] = alert.alert_id;
    facts["Rule ID"] = alert.rule_id;
  }
  const rule = !historical && rules?.find(entry => entry.rule_id === alert.rule_id);
  const watch = rule && mode(rule) === "stream" && !document.querySelector("dialog[open]")
    ? () => replay.watch(rule, alert.symbol) : undefined;
  inspect(historical ? "Backtest result" : "Alert details", facts, alert.values, watch);
}

function showEvents(target, items, historical = false) {
  const active = target.contains(document.activeElement) ? document.activeElement.dataset.key : null;
  const heading = target === alertList ? html`<div class="event-head"><span>Symbol</span><span>Rule</span><span>Price</span><span>Triggered</span></div>` : "";
  render(target, html`${heading}${items.map((alert, index) => html`
    <button class="plain event" data-index="${index}" data-key="${alert.alert_id || index}" aria-haspopup="dialog">
      <strong>${alert.symbol}</strong>
      <span class="event-name">${alertName(alert)}${alert.values?.news ? html`<small>${alert.values.news.title}</small>` : ""}</span>
      <span class="quote">${alert.values?.news ? "News" : number(alert.values?.price)}</span>
      <time title="${timestamp(alert.triggered_at, true)}">${timestamp(alert.triggered_at)}</time>
      ${icon("right", "small")}
    </button>`)}
    ${target === alertList && alerts.length === recentLimit ? html`<p class="note history-note">Showing the latest ${recentLimit} alerts across all symbols.</p>` : ""}`);
  for (const button of target.querySelectorAll(".event")) {
    button.addEventListener("click", () => inspectAlert(items[button.dataset.index], historical));
    if (button.dataset.key === active) button.focus({ preventScroll: true });
  }
}

function drawAlerts() {
  const selected = filter.value;
  const symbols = [...new Set(alerts.map(alert => alert.symbol))].sort();
  render(filter, html`<option value="">All symbols</option>${symbols.map(symbol => html`<option>${symbol}</option>`)}`);
  if (symbols.includes(selected)) filter.value = selected;
  filter.hidden = symbols.length < 2;
  alertList.className = "";
  count("alerts", alerts.length);
  if (!alerts.length) {
    const watching = rules?.length === 1 && mode(rules[0]) === "stream" && status?.mode !== "offline";
    render(alertList, html`<div class="empty-alerts">${icon("bell")}<div><strong>${watching ? "Waiting for the first match" : "No alerts yet"}</strong>
      <p>${watching ? "A match fires once. The condition must turn false before it can fire again." : "Saved rules send alerts here. Synthetic replays stay on the chart."}</p></div></div>`);
    return;
  }
  showEvents(alertList, alerts.filter(alert => !filter.value || alert.symbol === filter.value));
}

function statusRows() {
  const { stream, credits } = status || {};
  return html`<div><dt>Stream subscriptions</dt><dd>${number(stream?.subscribed)}${status?.stream_limit ? ` / ${number(status.stream_limit)}` : ""}</dd></div>
    <div><dt>Ticks received</dt><dd>${number(stream?.ticks)}</dd></div>
    <div><dt>Credits this minute</dt><dd>${credits?.limit > 0 ? `${number(credits.used)} / ${number(credits.limit)}` : "—"}</dd></div>`;
}

function drawStatus(data) {
  const demoChanged = Boolean(status?.demo) !== Boolean(data?.demo);
  status = data;
  replay.initialize(data?.demo);
  if (demoChanged) {
    templateMenu(find("#template-list"));
    if (rules?.length === 0) drawRules();
  }
  const state = !data ? "error" : data.mode === "offline" ? "offline" : data.mode === "fixture" ? "fixture" : data.stream?.connected ? "live" : "idle";
  const [label, short] = {
    live: ["Stream connected", "Live"], offline: ["Stream offline", "Offline"],
    fixture: ["Demo feed", "Demo"],
    idle: ["Stream disconnected", "Idle"], error: ["Engine unreachable", "Error"],
  }[state];
  statusButton.dataset.state = state;
  statusButton.dataset.short = short;
  statusButton.setAttribute("aria-label", `Engine status: ${label}`);
  find("#stream-name").textContent = label;
  if (status) render("#metrics", html`<dl aria-label="Engine activity">${statusRows()}</dl>`);
  else find("#metrics").textContent = "";
  const details = find("dialog[open] #status-body");
  if (details) render(details, statusDetails());
}

function latency(sample, percentile) {
  const value = sample?.[percentile];
  return sample?.count > 0 && Number.isFinite(value) ? `${number(value / 1000)} ms` : "—";
}

function statusDetails() {
  const copy = {
    live: "The engine is connected to the market stream. Activity counts cover all users.",
    fixture: status?.demo ? "This demo uses simulated prices, reports and news. Stopping the server clears this session." : "This server uses a test feed, not current market data.",
    offline: "You can save rules, run replays and send EVAL: ticks. Run the demo for simulated prices or set TWELVE_DATA_API_KEY_FILE and restart for live data.",
    idle: "The market stream is not connected. Saved rules remain in place. Activity counts cover all users.",
    error: "Could not reach the engine. Check your connection and refresh the workspace.",
  };
  const ticks = status?.ingress_to_commit_us;
  const firings = status?.alert_ingress_to_commit_us;
  return html`
    <p>${copy[statusButton.dataset.state] || "Checking the market stream…"}</p>
    ${ticks || firings ? html`<h3 id="latency-heading">WebSocket latency</h3>
      <p class="note">Receipt to commit, including queue and warm-up time. Each row covers up to 4,096 recent samples.</p>
      <table class="observations latency" aria-labelledby="latency-heading">
        <thead><tr><th scope="col">Event</th><th scope="col">Samples</th><th scope="col">Median</th><th scope="col">p99</th></tr></thead>
        <tbody>${[["Ticks", ticks], ["Alerts", firings]].map(([label, sample]) => html`<tr>
          <th scope="row">${label}</th><td>${number(sample?.count)}</td><td>${latency(sample, "p50")}</td><td>${latency(sample, "p99")}</td>
        </tr>`)}</tbody>
      </table>
      <p class="note">Event to receipt · median: ${latency(status.event_to_ingress_us, "p50")}. The feed may round event times to the minute.</p>` : ""}
    ${status ? html`<h3>Indicator warm-up</h3>
      <dl class="facts">
        <div><dt>Ticks waiting for history</dt><dd>${number(status.waiting_for_history)}</dd></div>
        <div><dt>History fallbacks</dt><dd>${number(status.history_fallbacks)}</dd></div>
        <div><dt>Indicator instances</dt><dd>${number(status.indicators)}</dd></div>
      </dl>
      <h3>Engine activity</h3>
      <dl class="facts">${statusRows()}
      <div><dt>All rules</dt><dd>${number(status.rules)}</dd></div>
      <div><dt>Stream symbols</dt><dd>${number(status.symbols)}</dd></div>
      <div><dt>Shared plans across symbols</dt><dd>${number(status.groups)}</dd></div>
      <div><dt>Cache hits</dt><dd>${number(status.credits?.cache_hits)}</dd></div>
      <div><dt>Coalesced requests</dt><dd>${number(status.credits?.coalesced)}</dd></div>
      <div><dt>Running market jobs</dt><dd>${number(status.active_jobs)}</dd></div>
      <div><dt>Waiting market jobs</dt><dd>${number(status.pending_jobs)}</dd></div>
      <div><dt>Queued ticks</dt><dd>${number(status.queue)}</dd></div>
      <div><dt>Late ticks skipped</dt><dd>${number(status.late_live_ticks)}</dd></div>
      <div><dt>Rejected subscriptions</dt><dd>${number(status.stream?.rejected)}</dd></div>
      </dl>` : ""}`;
}

function showStatus() {
  sheet("Engine status", html`<div class="sheet-body"><div id="status-body">${statusDetails()}</div>
    <p class="api-link"><a href="/openapi.json" target="_blank" rel="noopener">Open API schema (JSON)</a></p></div>`, "small");
}

function clearNotice() {
  clearTimeout(notice);
  document.body.classList.remove("fresh-alert");
  find("#new-alert").textContent = "";
}

async function fetchList(key, path = key) {
  const response = await fetchJSON(endpoint(path), { etag: versions[key] });
  if (response) return { rows: list(response.data, key), etag: response.etag };
}

function updateList(key, result, etag) {
  versions[key] = etag;
  const previous = key === "rules" ? rules : alerts;
  const id = key === "rules" ? "rule_id" : "alert_id";
  if (previous?.length === result.length && result.every((item, index) => item[id] === previous[index][id])) return;
  if (key === "rules") {
    rules = result;
    drawRules();
    if (alerts?.length === 0) drawAlerts();
  } else {
    alerts = result;
    drawAlerts();
    if (previous && result.length && result[0].alert_id !== previous[0]?.alert_id) {
      const noticeText = find("#new-alert");
      noticeText.textContent = `New alert: ${result[0].symbol} · ${alertName(result[0])}`;
      document.body.classList.add("fresh-alert");
      clearTimeout(notice);
      notice = setTimeout(clearNotice, 2400);
    }
  }
}

async function refresh(manual = false) {
  clearTimeout(timer);
  const current = ++revision;
  const refreshButton = find("#refresh");
  if (manual) refreshButton.disabled = true;
  const results = await Promise.allSettled([
    request("/status").then(data => { replay.initialize(data.demo); return data; }),
    fetchList("rules"),
    fetchList("alerts", `alerts?limit=${recentLimit}`),
  ]);
  if (current !== revision) return;
  refreshButton.disabled = false;
  drawStatus(results[0].value);
  for (const [key, result] of [["rules", results[1]], ["alerts", results[2]]]) {
    if (result.status === "fulfilled") {
      if (result.value) updateList(key, result.value.rows, result.value.etag);
    } else if (key === "rules" ? !rules : !alerts) {
      const target = key === "rules" ? ruleList : alertList;
      render(target, html`<span>Could not load ${key}. <button class="text-action">Retry</button></span>`);
      find("button", target).addEventListener("click", () => refresh(true));
    }
  }
  const error = results.find(item => item.status === "rejected");
  const warning = find("#warning");
  const message = error ? `Updates paused for some data. ${error.reason.message}` : "";
  warning.hidden = !error;
  if (message !== warning.textContent) warning.textContent = message;
  if (manual && !error) announce("Workspace refreshed");
  if (!document.hidden) timer = setTimeout(refresh, error ? 8000 : 4000);
}

function create(initial) {
  replay.stop();
  editRule({ initial, market: status, submit: async rule => {
    const data = await request(endpoint("rules"), "POST", rule);
    if (!data?.rule_id) throw new Error("Creation not confirmed. Check your rules before retrying.");
    search.value = "";
    ruleOffset = 0;
    if (rules) updateList("rules", [{ ...rule, rule_id: data.rule_id }, ...rules.filter(item => item.rule_id !== data.rule_id)]);
    ruleScroll.scrollTop = 0;
    if (mode(rule) === "stream" && ["live", "fixture"].includes(status?.mode) && !rule.symbols[0].startsWith("EVAL:")) {
      replay.watch({ ...rule, rule_id: data.rule_id });
    } else view("rules");
    announce("Rule created");
    refresh();
  } });
}

function confirmDelete(rule, details) {
  const dialog = sheet("Delete rule?", html`
    <div class="sheet-body"><p><strong>${rule.name}</strong> will stop monitoring ${rule.symbols.length === 1 ? rule.symbols[0] : `${rule.symbols.length} symbols`}. Past alerts will remain in history.</p></div>
    <footer><p class="error" role="alert" hidden></p>
      <button class="plain" data-close>Cancel</button><button class="destroy">Delete rule</button></footer>`, "small");
  const button = find(".destroy", dialog);
  button.addEventListener("click", async () => {
    const error = find(".error", dialog);
    error.hidden = true;
    dialog.setAttribute("aria-busy", "true");
    button.disabled = true;
    button.textContent = "Deleting…";
    try {
      await request(endpoint(`rules/${encodeURIComponent(rule.rule_id)}`), "DELETE");
      dialog.close();
      details.close();
      replay.remove(rule.rule_id);
      updateList("rules", rules.filter(item => item.rule_id !== rule.rule_id));
      announce("Rule deleted");
      refresh();
    } catch (reason) {
      error.textContent = reason.message;
      error.hidden = false;
    } finally {
      dialog.removeAttribute("aria-busy");
      button.textContent = "Delete rule";
      button.disabled = false;
    }
  });
}

function hasIndicator(condition) {
  return Boolean(condition.left?.indicator || condition.right?.indicator || (condition.all || condition.any)?.some(hasIndicator));
}

function backtestControls(rule) {
  if (mode(rule) === "news") return html``;
  if (rule.symbols.some(symbol => symbol.startsWith("EVAL:"))) return html`<p class="note">Test symbols have no market history.</p>`;
  if (status?.mode === "offline") return html`<p class="note">Backtests need daily prices. Start the demo or connect a market feed.</p>`;
  if (mode(rule) === "stream" && hasIndicator(rule.condition)) return html`<p class="note">Stream indicators use intraday candles. Test this rule with a synthetic replay instead of a daily backtest.</p>`;
  return html`<h3>Historical backtest</h3>
    <p class="note">${status?.demo ? "Uses simulated daily closes and sample reports." : "Uses closed daily candles and current field values."} Results stay out of alert history.</p>
    <div class="actions">
      <select aria-label="Backtest period" id="days"><option value="7">7 trading days</option><option value="14">14 trading days</option><option selected value="30">30 trading days</option></select>
      <button id="backtest">Run backtest</button>
    </div>
    <p id="outcome" class="note" role="status"></p><div id="results"></div>`;
}

async function backtest(dialog, rule) {
  const button = find("#backtest", dialog);
  const period = find("#days", dialog);
  const result = find("#results", dialog);
  const message = find("#outcome", dialog);
  button.disabled = period.disabled = true;
  message.className = "note";
  message.textContent = "Checking closed candles…";
  result.textContent = "";
  try {
    const data = await request(endpoint(`rules/${encodeURIComponent(rule.rule_id)}/backtest?days=${period.value}`), "GET", undefined, 120000);
    const events = list(data, "alerts");
    message.textContent = `${number(events.length)} ${events.length === 1 ? "alert" : "alerts"} over ${period.value} trading days.${events.length > 100 ? " Showing the latest 100." : ""}`;
    showEvents(result, events.slice(0, 100), true);
  } catch (reason) {
    message.className = "error";
    message.textContent = reason.message;
  } finally {
    button.disabled = period.disabled = false;
  }
}

function showRule(rule) {
  replay.stop();
  const details = sheet("Rule details", html`
    <div class="sheet-body">
      <h3>${rule.name}</h3><p class="formula">${summary(rule.condition)}</p>
      <dl class="facts">
        <div><dt>Symbols</dt><dd>${rule.symbols.join(", ")}</dd></div>
        <div><dt>Evaluation</dt><dd>${modes[mode(rule)]}</dd></div>
        <div><dt>Rule ID</dt><dd>${rule.rule_id}</dd></div>
      </dl>
      ${mode(rule) === "stream" ? html`<div class="actions trace-actions">
        <button id="watch-rule" class="primary">${icon("level")}Watch ticks</button>
        <button id="test-rule">${icon("sandbox")}Synthetic replay</button>
        </div><p class="note">The recorder shows recent committed ticks. Restarting clears the chart, not your alerts.</p>` : ""}
      ${backtestControls(rule)}
      <h3>Recent alerts</h3><div id="related"></div>
    </div>
    <footer><button class="plain danger" id="delete">${icon("remove")}Delete</button><button id="duplicate">${icon("copy")}Duplicate</button></footer>`);
  const related = find("#related", details);
  const recent = alerts?.filter(alert => alert.rule_id === rule.rule_id).slice(0, 10);
  if (recent?.length) showEvents(related, recent);
  else render(related, html`<p class="note">${alerts ? "No alerts for this rule in recent history." : "History unavailable."}</p>`);
  find("#delete", details).addEventListener("click", () => confirmDelete(rule, details));
  find("#duplicate", details).addEventListener("click", () => { details.close(); create({ ...rule, name: `${rule.name} copy` }); });
  find("#test-rule", details)?.addEventListener("click", () => { details.close(); replay.test(rule); });
  find("#watch-rule", details)?.addEventListener("click", () => { details.close(); replay.watch(rule); });
  find("#backtest", details)?.addEventListener("click", () => backtest(details, rule));
}

function switchUser() {
  replay.stop();
  const dialog = sheet("Switch user", html`
    <form>
      <div class="sheet-body">
        <p class="note">Enter a user ID to open its rules and history. IDs are shared identifiers, not passwords.</p>
        <label>User ID<input name="identity" required autofocus autocomplete="off" spellcheck="false" maxlength="256" value="${users[0]}"></label>
        ${users.length > 1 ? html`<h3>Recent users on this device</h3>${users.slice(1).map(user => html`<button class="plain recent" type="button" data-user="${user}">${user}${icon("right", "small")}</button>`)}` : ""}
      </div>
      <footer><p class="error" role="alert" hidden></p><button class="plain" type="button" data-close>Cancel</button><button class="primary">Switch user</button></footer>
    </form>`, "small");
  const form = find("form", dialog);
  const input = form.elements.identity;
  input.select();
  for (const button of dialog.querySelectorAll("[data-user]")) {
    button.addEventListener("click", () => { input.value = button.dataset.user; form.requestSubmit(); });
  }
  form.addEventListener("submit", event => {
    event.preventDefault();
    const user = input.value.trim();
    if (!validUser(user)) {
      const error = find(".error", form);
      error.textContent = "Use an ID of 1–256 bytes without slashes or control characters.";
      error.hidden = false;
      input.focus();
      return;
    }
    dialog.close();
    if (user === users[0]) return;
    remember(user);
    rules = alerts = undefined;
    versions = {};
    clearNotice();
    ruleOffset = 0;
    rulePages.hidden = true;
    ruleRange.textContent = search.value = "";
    filter.replaceChildren();
    find("#warning").hidden = true;
    find("#warning").textContent = "";
    filter.hidden = find("#filter").hidden = find("#templates").hidden = find("#pick-template").hidden = true;
    replay.reset();
    count("rules");
    count("alerts");
    ruleList.className = alertList.className = "loading";
    ruleList.textContent = "Loading rules…";
    alertList.textContent = "Loading alert history…";
    view("rules");
    announce(`Switched to ${user}`);
    refresh();
  });
}

try {
  const recent = JSON.parse(localStorage.getItem(storage));
  if (Array.isArray(recent)) users = recent.filter(validUser);
} catch { users = []; }
const random = crypto.getRandomValues(new Uint32Array(1))[0].toString(16).padStart(8, "0");
remember(users[0] || `desk-${random}`);
const replay = setupReplay(create, () => view("replay"), endpoint);
function templateMenu(target, dialog) {
  const options = status?.demo ? [demoRule, ...templates.slice(1)] : templates;
  render(target, html`${options.map((template, index) => status?.demo && !dialog && index === 0 ? "" : html`
    <button class="plain template" data-template="${index}" aria-haspopup="dialog">
      ${icon(template.icon)}<span><strong>${template.label}</strong><small>${template.hint}</small></span>${icon("right", "small")}
    </button>`)}`);
  target.onclick = event => {
    const button = event.target.closest("[data-template]");
    if (!button) return;
    dialog?.close();
    create(options[button.dataset.template]);
  };
}
templateMenu(find("#template-list"));
find("#pick-template").addEventListener("click", () => {
  const dialog = sheet("Rule templates", html`<div class="sheet-body"></div>`, "small");
  templateMenu(find(".sheet-body", dialog), dialog);
});
for (const button of document.querySelectorAll(".mobile-nav button")) {
  button.addEventListener("click", () => view(button.dataset.view));
}
find("#new-rule").addEventListener("click", () => create());
find("#user").addEventListener("click", switchUser);
find("#refresh").addEventListener("click", () => refresh(true));
statusButton.addEventListener("click", showStatus);
search.addEventListener("input", () => goToRules(0));
find("#first-rules").addEventListener("click", () => goToRules(0));
find("#prev-rules").addEventListener("click", () => goToRules(ruleOffset - rulePageSize));
find("#next-rules").addEventListener("click", () => goToRules(ruleOffset + rulePageSize));
find("#last-rules").addEventListener("click", () => goToRules(rules.length));
filter.addEventListener("change", drawAlerts);
ruleList.addEventListener("click", event => {
  const button = event.target.closest("[data-id]");
  if (button) showRule(rules.find(item => item.rule_id === button.dataset.id));
});
document.addEventListener("visibilitychange", () => {
  if (document.hidden) clearTimeout(timer);
  else refresh();
});
refresh();
