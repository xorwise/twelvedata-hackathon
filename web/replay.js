import { demoRule, editRule, templates } from "./editor.js";
import { find, html, icon, inspect, number, render, request, summary, timestamp } from "./ui.js";

const breakout = [
  67234, 67275, 67248, 67315, 67352, 67326, 67374, 67309, 67338, 67242,
  67263, 67194, 67203, 67299, 67285, 67365, 67431, 67406, 67480, 67543,
  67519, 67623, 67672, 67612, 67632, 67565, 67593, 67537, 67503, 67433,
  67459, 67351, 67375, 67319, 67253, 67291, 67270, 67395, 67428, 67405,
  67478, 67561, 67529, 67632, 67621, 67715, 67686, 67748, 67691, 67719,
  67608, 67634, 67578, 67531, 67465, 67488, 67415, 67429, 67338, 67387,
  67363, 67429, 67452, 67425, 67514, 67552, 67610, 67576, 67586, 67692,
  67665, 67712, 67679, 67791, 67714, 67756, 67680, 67648, 67675, 67632, 67721,
];

const examples = [
  { rule: templates[0], prices: breakout },
  {
    rule: { name: "Euro crosses 1.085", symbols: ["EUR/USD"], condition: { left: { price: {} }, op: "crosses_above", right: { value: 1.085 } } },
    prices: breakout.toReversed().map(price => Number((1.085 + (price - 67500) / 100000).toFixed(5))),
  },
  {
    rule: { name: "Ether climbs above its average", symbols: ["ETH/USD"], condition: { all: [
      { left: { price: {} }, op: "gt", right: { value: 2450 } },
      { left: { price: {} }, op: "gt", right: { indicator: { name: "sma", interval: "1min", time_period: 10 } } },
    ] } },
    prices: breakout.slice(10).map(price => Number((2450 + (price - 67500) / 12).toFixed(2))),
  },
];

function priceLevel(condition) {
  const children = condition.all || condition.any;
  if (children) return children.map(priceLevel).find(Number.isFinite);
  if (condition.left?.price) return condition.right?.value;
  if (condition.right?.price) return condition.left?.value;
}

function priceStudy(condition, frames) {
  const tests = frames[0].values?.tests;
  if (!tests?.length) return [];
  function leaves(node) {
    const children = node.all || node.any;
    return children ? children.flatMap(leaves) : [node];
  }
  for (const [index, item] of leaves(condition).entries()) {
    const side = item.left?.price ? "right" : item.right?.price ? "left" : null;
    if (!side || !["sma", "ema", "bbands"].includes(item[side]?.indicator?.name)) continue;
    const label = tests[index]?.[side];
    return frames.map(frame => frame.values?.current?.[label]);
  }
  return [];
}

function scale(frames, width, height, level, study) {
  const prices = frames.map(frame => frame.price).concat(study.filter(Number.isFinite));
  const low = Math.min(...prices);
  const high = Math.max(...prices);
  const extent = high - low || high * .02 || 1;
  const rawStep = extent / Math.max(3, Math.floor((height - 72) / 45));
  const power = 10 ** Math.floor(Math.log10(rawStep)) || 1;
  const step = ([1, 2, 2.5, 5, 10].find(amount => amount * power >= rawStep) || 10) * power;
  const floor = Math.floor(low / step) * step - (high === low ? step : 0);
  const ceiling = Math.ceil(high / step) * step + (high === low ? step : 0);
  const span = ceiling - floor || step;
  const ticks = Array.from({ length: Math.round(span / step) + 1 }, (_, index) => floor + index * step);
  const digits = Math.max(0, Math.min(12, -Math.floor(Math.log10(step)) + (step / power === 2.5 ? 1 : 0)));
  const axis = new Intl.NumberFormat("en-US", { minimumFractionDigits: digits, maximumFractionDigits: 12 });
  const label = value => {
    const text = axis.format(value);
    return text.length > 12 ? value.toExponential(3) : text;
  };
  const longest = Math.max(...ticks.map(value => label(value).length), level ? label(level).length : 0);
  const start = 10;
  const end = width - Math.max(60, longest * 7.3 + 15);
  const base = height - 46;
  const spacing = (end - start) / Math.max(1, frames.length - 1);
  const horizontal = index => frames.length === 1 ? (start + end) / 2 : start + index * spacing;
  const vertical = value => base - ((value - floor) / span) * (base - 34);
  return { start, end, base, label, horizontal, vertical, ticks, spacing };
}

function plot(frames, width, height, layout, level, study, offset) {
  const { start, end, base, label, horizontal, vertical, ticks, spacing } = layout;
  const threshold = Number.isFinite(level) ? vertical(level) : Infinity;
  const visible = threshold >= 22 && threshold <= base + 4;
  const path = frames.map((frame, index) => `${horizontal(index).toFixed(2)},${vertical(frame.price).toFixed(2)}`).join(" ");
  const studyPath = study.map((value, index) => {
    if (!Number.isFinite(value)) return "";
    const action = Number.isFinite(study[index - 1]) ? "L" : "M";
    return `${action}${horizontal(index).toFixed(2)},${vertical(value).toFixed(2)}`;
  }).join(" ");
  const minSpacing = frames.length > 1440 ? 114 : 68;
  const stride = [1, 2, 5, 10, 15, 20, 30, 60, 120, 240, 360, 720, 1440, 2880].find(step => spacing * step >= minSpacing) || frames.length;
  const times = [0];
  for (let index = stride; index < frames.length - 1; index += stride) {
    if ((frames.length - 1 - index) * spacing >= minSpacing * .8) times.push(index);
  }
  if (frames.length > 1) times.push(frames.length - 1);
  const track = [];
  const fires = [];
  let count = 0;
  let previousMarker = -Infinity;
  let from = null;
  frames.forEach((frame, index) => {
    const position = horizontal(index);
    if (frame.match && from === null) from = Math.max(start, position - spacing / 2);
    if (from !== null && (!frame.match || index === frames.length - 1)) {
      const last = frame.match ? end : position - spacing / 2;
      track.push(html`<rect class="match-span" x="${from}" y="${base + 13}" width="${Math.max(1, last - from)}" height="4" rx="2"/>`);
      from = null;
    }
    const changed = frame.actual && frame.actual.fired !== frame.fired;
    const point = vertical(frame.price);
    if (changed) {
      fires.push(html`<g class="${frame.fired ? "added-mark" : "removed-mark"}" data-change="${index}" transform="translate(${position} ${point})">
        <circle r="6"/><path d="${frame.fired ? "M-3 0H3M0-3V3" : "M-3 0H3"}"/></g>`);
    }
    if (!frame.fired) return;
    count++;
    if (position - previousMarker < 32 || count >= 100) {
      if (!changed) fires.push(html`<circle class="beacon" cx="${position}" cy="${point}" r="4"/>`);
      return;
    }
    previousMarker = position;
    fires.push(html`<g transform="translate(${position} ${point})">
      <path d="M0 ${changed ? -7 : 0}V-16" stroke="var(--amber)" stroke-width="1.5"/>
      ${changed ? "" : html`<circle class="beacon" r="4.5"/>`}<circle class="beacon" cy="-23" r="11"/>
      <text class="beacon-text" y="-19" text-anchor="middle">${count}</text></g>`);
  });
  return html`
    <defs><linearGradient id="water" x1="0" x2="0" y1="0" y2="1">
      <stop stop-color="var(--mint)" stop-opacity=".2"/><stop offset="1" stop-color="var(--mint)" stop-opacity=".005"/>
    </linearGradient></defs>
    ${ticks.map(value => html`
      <line class="grid-line" x1="${start}" x2="${end}" y1="${vertical(value)}" y2="${vertical(value)}"/>
      ${!visible || Math.abs(vertical(value) - threshold) > 17 ? html`<text class="axis" text-anchor="end" x="${width}" y="${vertical(value) + 4}">${label(value)}</text>` : ""}`)}
    <polygon points="${start},${base} ${path} ${end},${base}" fill="url(#water)"/>
    ${visible ? html`<line class="threshold" x1="${start}" x2="${end}" y1="${threshold}" y2="${threshold}"/>
      <text class="threshold-label" text-anchor="end" x="${width}" y="${threshold + 4}">${label(level)}</text>` : ""}
    ${studyPath ? html`<path class="reference-line" d="${studyPath}"/>` : ""}
    <polyline class="price-line" points="${path}"/>
    <rect class="match-track" x="${start}" y="${base + 13}" width="${end - start}" height="4" rx="2"/>
    <text class="axis" text-anchor="end" x="${width}" y="${base + 19}">Match</text>
    ${track}
    ${times.map(index => {
      const time = offset === undefined ? frames[index].timestamp.slice(frames.length > 1440 ? 5 : 11, 16).replace("T", " ") : `#${number(offset + index + 1)}`;
      const anchor = index === 0 ? "start" : index === frames.length - 1 ? "end" : "middle";
      return html`<text class="axis" data-time="${index}" text-anchor="${anchor}" x="${horizontal(index)}" y="${height - 6}">${time}</text>`;
    })}
    <line class="crosshair" y1="8" y2="${base + 18}"/>
    ${fires}<circle class="cursor-point" r="5"/>
    <g class="cursor-time"><rect class="cursor-bg" x="-26" y="-15" width="52" height="21" rx="4"/>
      <text class="cursor-label" text-anchor="middle"></text></g>`;
}

function decision(frame, previous) {
  const previousPrice = previous?.price ?? frame.values?.previous?.price;
  if (frame.actual?.fired && !frame.fired) return ["Removed", "removed", "Only the saved rule fired"];
  if (frame.actual && frame.fired && !frame.actual.fired) return ["Added", "added", "Only the test would fire"];
  if (frame.actual && frame.fired) return ["Unchanged", "fired", "Both rules fire here"];
  if (frame.fired) return ["Alert fired", "fired", Number.isFinite(previousPrice) ? `${number(previousPrice)} → ${number(frame.price)}` : "Condition became true"];
  if (frame.match) return ["Still matched", "held", "No repeat alert"];
  if (previous?.match) return ["Rearmed", "", "Condition is false again"];
  if (Object.values(frame.values?.current || {}).includes(null)) return ["No match", "", "Waiting for candle data"];
  return ["No match", "", "Waiting for a match"];
}

function traceChart(frames, level, study, onSelect, offset) {
  const chart = find("#chart");
  const focused = chart.contains(document.activeElement);
  const source = frames[0].actual ? "What-if" : offset === undefined ? "Synthetic" : "Recorded";
  chart.className = "";
  render(chart, html`<svg xmlns="http://www.w3.org/2000/svg" role="slider" tabindex="0" aria-label="${source} price by tick. Use arrow keys to step through the replay." aria-valuemin="1" aria-valuemax="${frames.length}"></svg>`);
  const svg = find("svg", chart);
  if (focused) svg.focus({ preventScroll: true });
  chart.title = "Click or drag to select a tick. The mint strip marks matching ticks.";
  let layout;
  let position = 0;
  function move(index) {
    position = index;
    if (!layout) return;
    const frame = frames[position];
    const horizontal = layout.horizontal(position);
    const vertical = layout.vertical(frame.price);
    const time = frame.timestamp.slice(11, 16);
    const label = Math.max(26, Math.min(horizontal, layout.end - 26));
    find(".crosshair", svg).setAttribute("transform", `translate(${horizontal} 0)`);
    const cursor = find(".cursor-point", svg);
    cursor.setAttribute("transform", `translate(${horizontal} ${vertical})`);
    if (frame.actual) {
      const marker = find(`[data-change="${index}"]`, svg);
      cursor.classList.toggle("changed", Boolean(marker));
      svg.append(cursor);
      if (marker) svg.append(marker);
    }
    find(".cursor-time", svg).setAttribute("transform", `translate(${label} ${layout.base + 40})`);
    find(".cursor-label", svg).textContent = time;
    for (const tick of svg.querySelectorAll("[data-time]")) {
      const distance = Math.abs(layout.horizontal(Number(tick.dataset.time)) - label);
      const gap = (frames.length > 1440 ? 76 : 47) + (tick.getAttribute("text-anchor") === "middle" ? 0 : 17);
      tick.setAttribute("visibility", distance < gap ? "hidden" : "visible");
    }
    svg.setAttribute("aria-valuenow", index + 1);
    svg.setAttribute("aria-valuetext", `Tick ${(offset ?? 0) + index + 1}, ${time} UTC, ${number(frame.price)}, ${decision(frame, frames[index - 1])[0]}`);
  }
  const resize = new ResizeObserver(() => {
    const { clientWidth: width, clientHeight: height } = chart;
    if (!width || !height) return;
    layout = scale(frames, width, height, level, study);
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    render(svg, plot(frames, width, height, layout, level, study, offset));
    move(position);
  });
  resize.observe(chart);
  function scrub(event) {
    if (!layout) return;
    const relative = event.clientX - svg.getBoundingClientRect().left - layout.start;
    const index = Math.round(relative / layout.spacing);
    onSelect(Math.max(0, Math.min(frames.length - 1, index)));
  }
  svg.addEventListener("pointerdown", event => {
    if (event.button !== 0) return;
    svg.setPointerCapture(event.pointerId);
    scrub(event);
  });
  svg.addEventListener("pointermove", event => {
    if (svg.hasPointerCapture(event.pointerId)) scrub(event);
  });
  svg.addEventListener("keydown", event => {
    const positions = { ArrowLeft: position - 1, ArrowDown: position - 1, ArrowRight: position + 1, ArrowUp: position + 1,
      PageDown: position - 10, PageUp: position + 10, Home: 0, End: frames.length - 1 };
    if (!Object.hasOwn(positions, event.key)) return;
    event.preventDefault();
    onSelect(Math.max(0, Math.min(frames.length - 1, positions[event.key])));
  });
  return { move, disconnect: () => resize.disconnect() };
}

export function setupReplay(create, showReplay, endpoint) {
  const scenarios = [...examples];
  const selector = find("#scenario");
  const play = find("#play");
  const chart = find("#chart");
  const jump = find("#jump");
  const toggle = find("#toggle-replay");
  const follow = find("#follow");
  const sandbox = find("#sandbox");
  const compare = find("#compare");
  const difference = find("#difference");
  const changes = find("#changes");
  const use = find("#use-replay");
  const origin = find("#origin");
  let index = 0;
  let timer;
  let graph;
  let current;
  let frames = [];
  let fires = [];
  let changed = [];
  let generation = 0;
  let recording;
  let refresh;
  function sourceMode(active) {
    clearTimeout(refresh);
    origin.removeAttribute("title");
    compare.hidden = true;
    difference.hidden = true;
    compare.textContent = "What if?";
    use.textContent = "Use as rule";
    follow.hidden = sandbox.hidden = !active;
    find("#edit-replay").hidden = find("#use-replay").hidden = active;
    find("#replay-heading").textContent = active ? "Flight recorder" : "Rule replay";
    selector.setAttribute("aria-label", active ? "Recorded symbol" : "Synthetic scenario");
    if (!active) {
      recording = null;
      origin.dataset.source = "sandbox";
      render(origin, html`${icon("sandbox", "small")}Synthetic data`);
    }
  }
  function following(active) {
    clearTimeout(refresh);
    if (!recording) return;
    recording.follow = active;
    if (recording.variant) return;
    origin.removeAttribute("title");
    follow.setAttribute("aria-pressed", active);
    follow.textContent = active ? "Following" : "Follow";
    follow.title = active ? "Pause automatic updates" : "Jump to the latest tick";
    const source = recording.symbol.startsWith("EVAL:") ? "Eval" : find("#status").dataset.state === "fixture" ? "Demo" : "Stream";
    origin.dataset.source = source === "Stream" ? "recording" : "test";
    origin.textContent = `${source}${active ? "" : " · Paused"}`;
  }
  function stop() {
    clearInterval(timer);
    timer = undefined;
    render(play, icon(index === frames.length - 1 ? "repeat" : "play"));
    play.title = index === frames.length - 1 ? "Restart replay" : "Play replay";
    play.setAttribute("aria-label", play.title);
  }
  function select(next, automatic = false, tracking = false) {
    if (recording && !tracking) following(false);
    index = next;
    const frame = frames[index];
    if (!automatic || index === frames.length - 1) stop();
    graph.move(index);
    find("#prev").disabled = index === 0;
    find("#next").disabled = index === frames.length - 1;
    find("#price").textContent = number(frame.price);
    find("#position").textContent = recording ? `Tick #${number(recording.offset + index + 1)}` : `Tick ${index + 1} / ${frames.length}`;
    const [state, kind, message] = decision(frame, frames[index - 1]);
    render("#decision", html`<strong class="${kind}">${frame.fired ? icon("bell", "small") : ""}${state}</strong>
      <span class="explanation">${message}</span>${icon("right", "small")}`);
    find("#decision").setAttribute("aria-label", `${state}. ${message}. Inspect tick ${(recording?.offset ?? 0) + index + 1}.`);
  }
  function choices() {
    render(selector, html`${scenarios.map(({ rule }, index) => html`<option value="${index}">${rule.symbols[0]} · ${rule.name}</option>`)}`);
  }
  function describe(rule, study = []) {
    find("#ticker-symbol").textContent = recording?.symbol || rule.symbols[0];
    find("#condition").title = find("#condition").textContent = summary(rule.condition);
    find("#condition").classList.toggle("reference", study.some(Number.isFinite));
  }
  function display(rule, result) {
    frames = result.frames;
    fires = frames.flatMap((frame, position) => frame.fired ? [position] : []);
    const study = priceStudy(rule.condition, frames);
    describe(rule, study);
    graph?.disconnect();
    graph = traceChart(frames, priceLevel(rule.condition), study, select, recording?.offset);
    find("#transport").hidden = false;
    play.disabled = frames.length === 1;
    jump.disabled = fires.length === 0;
    render(jump, html`${icon("bell", "small")}${fires.length} ${fires.length === 1 ? "alert" : "alerts"}`);
    compare.hidden = !recording;
    if (recording?.variant) {
      changed = frames.flatMap((frame, position) => frame.actual.fired !== frame.fired ? [position] : []);
      const added = changed.filter(position => frames[position].fired).length;
      const removed = changed.length - added;
      find("#original-count").textContent = `Original: ${fires.length - added + removed} · Test: ${fires.length}`;
      changes.disabled = !changed.length;
      render(changes, changed.length ? html`<span class="positive">${added} added</span><span class="removed">${removed} removed</span>${icon("right", "small")}` : html`No changes`);
      select(changed[0] ?? fires[0] ?? frames.length - 1);
    } else if (recording) select(frames.length - 1, false, true);
    else select(fires[Math.floor(fires.length / 2)] ?? frames.length - 1);
  }
  compare.addEventListener("click", () => {
    stop();
    following(false);
    const active = recording;
    const { symbol, observed, rule, variant } = active;
    const limit = frames.length;
    editRule({ initial: { ...(variant || rule), symbols: [symbol] }, compare: limit, submit: async proposal => {
      const result = await request(endpoint(`rules/${encodeURIComponent(rule.rule_id)}/compare`), "POST", {
        symbol, observed, limit, condition: proposal.condition,
      });
      if (recording !== active) return;
      if (result?.frames?.length !== limit || result.observed !== observed) throw new Error("Recorded ticks changed. Follow the rule and try again.");
      active.variant = proposal;
      active.studies = result.studies;
      find("#replay-heading").textContent = "What if?";
      origin.dataset.source = "test";
      origin.textContent = `Frozen · ${limit} ${limit === 1 ? "tick" : "ticks"}`;
      compare.textContent = "Adjust";
      follow.textContent = "Back";
      follow.removeAttribute("aria-pressed");
      follow.title = "Return to the recorded rule";
      sandbox.hidden = true;
      use.hidden = use.disabled = difference.hidden = false;
      use.textContent = "Save as new rule";
      selector.disabled = true;
      expand(true);
      display(proposal, result);
    } });
  });
  changes.addEventListener("click", () => select(changed.find(position => position > index) ?? changed[0]));
  function clearChart(message) {
    graph?.disconnect();
    frames = [];
    find("#price").textContent = jump.textContent = "";
    jump.disabled = true;
    compare.hidden = find("#transport").hidden = true;
    chart.removeAttribute("title");
    chart.className = "loading";
    render(chart, message);
  }
  async function updateTape() {
    const active = recording;
    if (!active?.follow || active.loading) return;
    const { rule, symbol } = active;
    active.loading = true;
    try {
      if (document.hidden || document.querySelector("dialog[open]") || !chart.getClientRects().length) return;
      const result = await request(endpoint(`rules/${encodeURIComponent(rule.rule_id)}/trace?symbol=${encodeURIComponent(symbol)}`));
      if (recording !== active || !active.follow) return;
      if (!result?.frames?.length) {
        const source = symbol.startsWith("EVAL:") ? "eval" : "market";
        active.observed = undefined;
        clearChart(html`<p class="waiting">Waiting for ${source} ticks on ${symbol}.<br>Only committed ticks appear here.</p>`);
        return;
      }
      if (active.observed === result.observed) return;
      active.observed = result.observed;
      active.offset = result.observed - result.frames.length;
      active.studies = result.studies;
      display(rule, result);
    } catch (reason) {
      if (recording !== active || !active.follow) return;
      following(false);
      origin.dataset.source = "error";
      origin.textContent = "Update failed";
      if (!frames.length) render(chart, html`<p class="error" role="alert">${reason.message} Choose Follow to retry.</p>`);
      else origin.title = reason.message;
    } finally {
      active.loading = false;
      if (recording === active && active.follow) refresh = setTimeout(updateTape, 1500);
    }
  }
  function watch(rule, symbol = rule.symbols[0]) {
    generation++;
    expand(true);
    showReplay();
    recording = { rule, symbol };
    sourceMode(true);
    following(true);
    describe(rule);
    selector.disabled = false;
    render(selector, html`${rule.symbols.map(item => html`<option value="${item}">${item} · ${rule.name}</option>`)}`);
    selector.value = symbol;
    clearChart(html`Loading recorded ticks…`);
    updateTape();
  }
  async function run(source) {
    const attempt = ++generation;
    stop();
    const { rule, prices } = source;
    const input = { name: rule.name, symbols: [rule.symbols[0]], condition: rule.condition };
    const ticks = prices.map((price, offset) => ({
      symbol: rule.symbols[0], price, timestamp: new Date(Date.UTC(2026, 0, 5, 9, offset)).toISOString(),
    }));
    const result = await request("/replay", "POST", { rule: input, ticks });
    if (attempt !== generation) return;
    if (!Array.isArray(result?.frames) || result.frames.length !== prices.length) throw new Error("Replay returned an incomplete tick sequence. Try again.");
    sourceMode(false);
    current = source;
    choices();
    if (!scenarios.includes(source)) selector.add(new Option(`${rule.symbols[0]} · Custom`, "custom"));
    selector.value = scenarios.includes(source) ? String(scenarios.indexOf(source)) : "custom";
    find("#edit-replay").disabled = find("#use-replay").disabled = false;
    display(rule, result);
  }
  async function load(source) {
    sourceMode(false);
    const attempt = generation + 1;
    stop();
    describe(source.rule);
    selector.disabled = find("#edit-replay").disabled = find("#use-replay").disabled = true;
    clearChart(html`Evaluating synthetic ticks…`);
    try {
      await run(source);
    } catch (reason) {
      if (attempt !== generation) return;
      chart.className = "unavailable";
      render(chart, html`<p class="error" role="alert">${reason.message}</p><button>Retry replay</button>`);
      find("button", chart).addEventListener("click", () => load(source));
    } finally {
      if (attempt === generation) selector.disabled = false;
    }
  }
  function edit(initial, prices) {
    stop();
    editRule({ initial, prices, submit: async (rule, series) => { await run({ rule, prices: series }); expand(true); showReplay(); } });
  }
  function expand(expanded) {
    stop();
    toggle.setAttribute("aria-expanded", expanded);
    toggle.title = expanded ? "Collapse replay" : "Expand replay";
    toggle.setAttribute("aria-label", toggle.title);
  }
  toggle.addEventListener("click", () => expand(toggle.getAttribute("aria-expanded") !== "true"));
  find("#prev").addEventListener("click", () => select(index - 1));
  find("#next").addEventListener("click", () => select(index + 1));
  jump.addEventListener("click", () => select(fires.find(position => position > index) ?? fires[0]));
  play.addEventListener("click", () => {
    if (timer) { stop(); return; }
    if (index === frames.length - 1) select(0);
    render(play, icon("pause"));
    play.title = "Pause replay";
    play.setAttribute("aria-label", play.title);
    timer = setInterval(() => select(index + 1, true), 420);
  });
  find("#decision").addEventListener("click", () => {
    stop();
    if (recording) following(false);
    const frame = frames[index];
    const title = recording ? `${frame.actual ? "Test" : "Recorded"} tick #${number(recording.offset + index + 1)}` : `Synthetic tick ${index + 1}`;
    inspect(title, {
      ...(recording ? { Rule: recording.rule.name } : {}),
      Symbol: frame.symbol, "Event time": timestamp(frame.timestamp, true), Price: number(frame.price),
      ...(frame.evaluated_at ? { "Evaluated at": timestamp(frame.evaluated_at, true) } : {}),
      ...(frame.actual ? { "Saved rule": summary(recording.rule.condition), "Original alert": frame.actual.fired ? "Yes" : "No", "Test alert": frame.fired ? "Yes" : "No" } : {}),
      Matched: frame.match ? "Yes" : "No", Decision: decision(frame, frames[index - 1])[0],
      ...(recording?.studies?.length && index === frames.length - 1 ? { "Indicators ready": `${recording.studies.filter(item => item.ready).length} / ${recording.studies.length}` } : {}),
    }, frame.values);
  });
  selector.addEventListener("change", () => recording ? watch(recording.rule, selector.value) : load(scenarios[selector.value] || current));
  follow.addEventListener("click", () => {
    stop();
    if (recording.variant) return watch(recording.rule, recording.symbol);
    following(!recording.follow);
    if (!frames.length) chart.textContent = recording.follow ? "Loading recorded ticks…" : "Paused. Choose Follow to load recorded ticks.";
    if (recording.follow) {
      if (frames.length) select(frames.length - 1, false, true);
      updateTape();
    }
  });
  sandbox.addEventListener("click", () => load(current || scenarios[0]));
  find("#edit-replay").addEventListener("click", () => edit(current.rule, current.prices));
  use.addEventListener("click", () => {
    stop();
    const variant = recording?.variant;
    create(variant ? { ...variant, name: `${variant.name} (variant)` } : current.rule);
  });
  document.addEventListener("visibilitychange", () => { if (document.hidden) stop(); });
  return {
    initialize(demo) {
      if (generation) return;
      if (demo) scenarios[0] = { rule: demoRule, prices: breakout.map(price => (price - 47500) / 200) };
      choices();
      load(scenarios[0]);
    },
    stop,
    watch,
    remove(id) {
      if (recording?.rule.rule_id === id) load(current || scenarios[0]);
    },
    reset() {
      if (recording || (current && !scenarios.includes(current))) {
        current = null;
        choices();
        load(scenarios[0]);
      }
    },
    test(rule) {
      const symbol = rule.symbols[0];
      const sample = scenarios.find(scenario => scenario.rule.symbols[0] === symbol);
      const target = priceLevel(rule.condition);
      const prices = target > 0 ? breakout.map(price => Number((price * target / 67500).toPrecision(7))) : sample?.prices || breakout;
      edit({ ...rule, symbols: [symbol] }, prices);
    },
  };
}
