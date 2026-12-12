const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");

const base = process.argv[2];
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
const directory = path.resolve(".cache/ui");

async function exercise(browser) {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, reducedMotion: "reduce" });
  const errors = [];
  const responses = [];
  const statuses = [];
  const validators = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("response", response => {
    const url = new URL(response.url());
    responses.push(url.pathname);
    if (url.pathname === "/status") statuses.push(response.json());
    if (url.pathname.endsWith("/rules") && response.request().method() === "GET") validators.push(response.request().headerValue("if-none-match"));
    if (response.status() >= 400 || url.origin !== base) errors.push(`${response.status()} ${url.pathname}`);
  });
  page.on("console", message => { if (message.type() === "error") errors.push(message.text()); });
  page.setDefaultTimeout(12000);
  const click = selector => page.locator(selector).first().click();
  const wait = selector => page.locator(selector).first().waitFor();
  const close = () => page.keyboard.press("Escape");
  const checkMarker = async kind => {
    assert.equal(await page.textContent("#decision strong"), kind);
    const marker = await page.locator("#chart .cursor-point").evaluate(point => {
      const bounds = point.getBoundingClientRect();
      const hit = document.elementFromPoint(bounds.left + bounds.width / 2, bounds.top + bounds.height / 2);
      return hit?.closest("[data-change]")?.getAttribute("class");
    });
    assert.equal(marker, `${kind.toLowerCase()}-mark`, `${kind} symbol hidden under the cursor`);
  };
  const checkLatency = async () => {
    await wait("#status-body .latency");
    const rows = await page.locator(".latency tbody tr").evaluateAll(items => items.map(row => [...row.cells].map(cell => cell.textContent)));
    const format = value => value.toLocaleString("en-US", { maximumSignificantDigits: 13 });
    const row = (label, sample) => [label, format(sample.count), ...[sample.p50, sample.p99].map(value => sample.count ? `${format(value / 1000)} ms` : "—")];
    const samples = await Promise.all(statuses);
    assert.ok(samples.some(data => JSON.stringify(rows) === JSON.stringify([
      row("Ticks", data.ingress_to_commit_us), row("Alerts", data.alert_ingress_to_commit_us),
    ])), `Unexpected WebSocket latency: ${JSON.stringify(rows)}`);
    return rows;
  };
  const shot = async (label, width, height) => {
    await page.setViewportSize({ width, height });
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, `${label} horizontal overflow`);
    if (width <= 520 && !await page.locator("dialog[open]").count()) {
      const layout = await page.locator(".replay .section-head").evaluate(head => {
        const title = head.querySelector("h2").getBoundingClientRect();
        const source = head.querySelector("#origin").getBoundingClientRect();
        const actions = [...head.querySelectorAll("button:not([hidden])")].map(button => button.getBoundingClientRect()).filter(rect => rect.width);
        return title.bottom > source.top && source.bottom > title.top && actions.length === 3 &&
          actions.every(rect => rect.top >= title.bottom && rect.top === actions[0].top && rect.height >= 44);
      });
      assert.ok(layout, `${label} source and actions should occupy separate rows`);
    }
    await page.screenshot({ path: path.join(directory, `${label}.png`) });
  };
  try {
    await page.goto(base);
    await wait("#chart .price-line");
    await wait("#status[data-state=fixture]");
    assert.equal(await page.locator("#chart .beacon-text").count(), 3);
    await shot("sandbox", 1440, 900);
    await click("#status");
    assert.equal((await checkLatency())[1][1], "0");
    await close();
    await page.locator("#chart svg").press("Home");
    await click("#next");
    assert.equal(await page.textContent("#position"), "Tick 2 / 81");
    await click("#use-replay");
    await page.fill('[name="symbols"]', "btc/usd, BTC/USD, EUR/USD");
    await page.fill('[name="title"]', "Breakout above 100");
    await page.fill("dialog .value", "100");
    await click('dialog [type="submit"]');
    await wait('#follow[aria-pressed="true"]');
    assert.equal(await page.locator("#scenario option").count(), 2);
    assert.equal(await page.inputValue("#scenario"), "BTC/USD");
    await wait("#chart .beacon");
    await wait("#alert-list .event");
    await page.waitForFunction(() => Number(document.querySelector("#chart svg")?.getAttribute("aria-valuemax")) >= 5);
    await click("#prev");
    await wait('#follow[aria-pressed="false"]');
    await shot("recorded", 1440, 900);
    await shot("recorded-mobile", 390, 844);
    await shot("recorded-small", 320, 680);
    await shot("recorded-tablet", 800, 900);
    await page.setViewportSize({ width: 1440, height: 900 });
    await click("#decision");
    await wait("dialog .observations");
    assert.match(await page.textContent("dialog h2"), /Recorded tick/);
    assert.match(await page.textContent("dialog"), /Evaluated at/);
    await close();
    const frozenCount = await page.getAttribute("#chart svg", "aria-valuemax");
    await click("#compare");
    await page.fill("dialog .value", "110");
    await click('dialog [type="submit"]');
    await wait("#changes:not(:disabled)");
    assert.equal(await page.getAttribute("#chart svg", "aria-valuemax"), frozenCount);
    assert.match(await page.textContent("#original-count"), /Test: 0/);
    await wait("#chart .removed-mark");
    await click("#changes");
    await checkMarker("Removed");
    await click("#decision");
    assert.match(await page.textContent("dialog"), /Original alertYesTest alertNo/);
    await close();
    await shot("comparison", 1440, 900);
    await click("#toggle-replay");
    await shot("comparison-small", 320, 680);
    await wait("#changes");
    await checkMarker("Removed");
    await page.setViewportSize({ width: 1440, height: 900 });
    await click("#toggle-replay");
    await click("#use-replay");
    assert.equal(await page.inputValue("dialog .value"), "110");
    await close();
    assert.equal(await page.locator(".rule").count(), 1);
    await click("#compare");
    await page.selectOption("dialog .operator", "lt");
    await page.fill("dialog .value", "100");
    await click('dialog [type="submit"]');
    await wait("#chart .added-mark");
    await wait("#chart .removed-mark");
    await click("#jump");
    await shot("comparison-mixed", 320, 680);
    await checkMarker("Added");
    await click("#changes");
    await checkMarker("Removed");
    await page.setViewportSize({ width: 1440, height: 900 });
    await click("#follow");
    await wait('#follow[aria-pressed="true"]');
    await page.selectOption("#scenario", "EUR/USD");
    await wait("#chart .price-line");
    assert.equal(await page.textContent("#ticker-symbol"), "EUR/USD");
    await click(".rule");
    await click("#backtest");
    await wait("#results .event");
    await click("#results .event");
    await wait("dialog .observations");
    await close();
    await close();
    await click("#alert-list .event");
    await wait("dialog .observations");
    await shot("evidence", 1280, 810);
    await close();
    await click("#sandbox");
    await wait("#use-replay");
    await page.selectOption("#scenario", "2");
    await wait("#chart .reference-line");
    await click(".rule");
    await click("#watch-rule");
    await wait("#chart .beacon");
    await click("#status");
    const rows = await checkLatency();
    assert.ok(Number(rows[1][1]) > 0);
    assert.match(await page.textContent("dialog"), /Receipt to commit/);
    assert.match(await page.textContent("dialog"), /Ticks waiting for history/);
    assert.match(await page.textContent("dialog"), /History fallbacks/);
    await shot("status", 1440, 900);
    await shot("status-small", 320, 680);
    assert.ok(await page.locator("dialog").evaluate(element => element.scrollWidth <= element.clientWidth));
    await close();
    await page.setViewportSize({ width: 1440, height: 900 });
    await click(".rule");
    await click("#delete");
    await click("dialog .destroy");
    await wait(".empty-rules");
    await wait("#use-replay");
    await wait("#alert-list .event");
    const owner = await page.textContent("#user-id");
    const rules = `${base}/users/${encodeURIComponent(owner)}/rules`;
    const response = await page.request.post(rules, { data: {
      name: "Default outputs", symbols: ["EVAL:Defaults"], condition: {
        left: { indicator: { name: "macd", interval: "5min" } }, op: "gt",
        right: { indicator: { name: "bbands", interval: "5min" } },
      },
    } });
    assert.equal(response.status(), 201);
    await click("#refresh");
    await wait(".rule .description");
    assert.match(await page.textContent(".rule .description"), /MACD line .* above BBANDS upper band/);
    await click(".rule");
    await click("#duplicate");
    assert.equal(await page.inputValue(".left .output"), "macd");
    assert.equal(await page.inputValue(".right .output"), "upper_band");
    await close();
    await click(".rule");
    await click("#delete");
    await click("dialog .destroy");
    await wait(".empty-rules");
    assert.ok((await Promise.all(validators)).some(Boolean), "Expected a conditional GET for unchanged rules");
    assert.deepEqual(errors, []);
    console.log(`UI passed: ${responses.length} actual responses, isolated fixture WebSocket, four viewport sizes`);
  } catch (error) {
    console.error(errors);
    await page.screenshot({ path: path.join(directory, "failure.png") });
    throw error;
  }
}

async function firstAlert(browser) {
  const page = await browser.newPage({ viewport: { width: 320, height: 680 }, reducedMotion: "reduce", hasTouch: true });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.setDefaultTimeout(15000);
  const tab = name => page.locator(`.mobile-nav [data-view="${name}"]`).tap();
  try {
    await page.goto(base);
    if (!(await (await page.request.get(`${base}/status`)).json()).demo) return;
    await tab("rules");
    await page.locator("#try-alert").tap();
    assert.equal(await page.inputValue('[name="symbols"]'), "BTC/USD");
    assert.equal(await page.inputValue("dialog .value"), "100");
    await page.locator('dialog [type="submit"]').tap();
    await page.locator('#follow[aria-pressed="true"]').waitFor();
    await page.locator("#chart .beacon").first().waitFor();
    await tab("alerts");
    await page.locator("#alert-list .event").first().tap();
    await page.locator("dialog .observations").waitFor();
    await page.locator("#watch-alert").tap();
    await page.locator("#chart .beacon").first().waitFor();
    assert.equal(await page.textContent("#ticker-symbol"), "BTC/USD");
    await tab("rules");
    await page.locator(".rule").tap();
    await page.locator("#delete").tap();
    await page.locator("dialog .destroy").tap();
    await page.locator("#try-alert").waitFor();
    assert.deepEqual(errors, []);
    console.log("Mobile demo passed: prefilled alert → history → evidence → recorded ticks → delete");
  } catch (error) {
    await page.screenshot({ path: path.join(directory, "first-alert-failure.png") });
    throw error;
  } finally {
    await page.close();
  }
}

async function run() {
  await fs.mkdir(directory, { recursive: true });
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  try {
    await exercise(browser);
    await firstAlert(browser);
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
