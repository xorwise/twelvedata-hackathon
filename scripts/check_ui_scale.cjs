const assert = require("node:assert/strict");
const { chromium } = require("playwright");

const base = process.argv[2];
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
const owner = "scale-desk";
const rules = `/users/${owner}/rules`;

async function api(path, body) {
  const response = await fetch(base + path, {
    method: body ? "POST" : "GET", redirect: "error",
    headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  });
  assert.ok(response.ok, `${path}: ${response.status}`);
  return response.json();
}

async function seed() {
  const status = await api("/status");
  assert.ok(status.mode === "offline" && status.rules === 0 && status.alerts === 0, "Use a fresh, isolated offline server");
  const create = (name, symbol) => api(rules, {
    name, symbols: [symbol], condition: { left: { price: {} }, op: "gt", right: { value: 100 } },
  });
  await create("Earliest threshold", "EVAL:EARLY");
  let index = 0;
  await Promise.all(Array.from({ length: 8 }, async () => {
    while (index < 3000) await create(`Momentum level ${index++}`, "EVAL:LEVEL");
  }));
  await api("/eval/ticks", { ticks: [
    { symbol: "EVAL:LEVEL", price: 101, timestamp: "2026-01-02T10:00:00Z" },
    { symbol: "EVAL:EARLY", price: 90, timestamp: "2026-01-02T10:00:00Z" },
  ] });
  return (await api(rules)).rules.reverse().map(rule => rule.rule_id);
}

async function exercise(browser, expected) {
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 }, reducedMotion: "reduce" });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("response", response => {
    if (response.status() >= 400 || new URL(response.url()).origin !== base) errors.push(response.url());
  });
  await page.addInitScript(user => localStorage.setItem("latch.users", JSON.stringify([user])), owner);
  await page.goto(base);
  await page.locator("#next-rules").waitFor();
  const sample = await page.evaluate(() => {
    const list = document.querySelector("#rule-list");
    const next = document.querySelector("#next-rules");
    const ids = [];
    const costs = [];
    let peak = 0;
    for (let pageIndex = 0; pageIndex < 31; pageIndex++) {
      peak = Math.max(peak, list.childElementCount);
      for (const row of list.children) ids.push(row.dataset.id);
      if (next.disabled) break;
      next.focus();
      const start = performance.now();
      next.click();
      list.getBoundingClientRect();
      costs.push(performance.now() - start);
    }
    return { ids, costs, peak, focused: document.activeElement === list.firstElementChild };
  });
  assert.deepEqual(sample.ids, expected);
  assert.equal(sample.peak, 100);
  assert.equal(sample.costs.length, 30);
  assert.ok(sample.focused, "Focus must not fall through to the document on the last page");
  await page.keyboard.press("Enter");
  assert.equal(await page.textContent("dialog h3"), "Earliest threshold");
  await page.keyboard.press("Escape");
  await page.locator("#first-rules").press("Enter");
  await page.fill("#search", "eval:early");
  assert.equal(await page.locator(".rule").count(), 1);
  assert.equal(await page.textContent(".rule strong"), "Earliest threshold");
  await page.fill("#search", "momentum");
  await page.locator("#last-rules").press("Enter");
  assert.equal(await page.textContent("#rule-range"), "2,901–3,000 of 3,000");
  await page.setViewportSize({ width: 320, height: 680 });
  await page.click('.mobile-nav [data-view="rules"]');
  assert.ok(await page.locator(".rules").evaluate(rail => rail.scrollWidth <= rail.clientWidth));
  await page.locator("#prev-rules").press("Enter");
  assert.equal(await page.textContent("#rule-range"), "2,801–2,900 of 3,000");
  await page.setViewportSize({ width: 1280, height: 800 });
  const first = await page.locator(".rule").first().elementHandle();
  const event = await page.locator(".event").first().elementHandle();
  const unchanged = page.waitForResponse(response => response.url() === base + rules && response.status() === 304);
  await page.click("#refresh");
  await unchanged;
  await page.waitForSelector("#refresh:enabled");
  assert.ok(await event.evaluate(row => row.isConnected));
  await api("/eval/ticks", { ticks: [{ symbol: "EVAL:EARLY", price: 101, timestamp: "2026-01-02T10:01:00Z" }] });
  await page.click("#refresh");
  await page.waitForSelector(".fresh-alert");
  assert.equal(await page.textContent("#new-alert"), "New alert: EVAL:EARLY · Earliest threshold");
  assert.ok(await first.evaluate(row => row.isConnected));
  assert.equal(await page.locator("#alert-list .event").count(), 100);

  const switchUser = user => page.evaluate(identity => {
    document.querySelector("#user").click();
    const form = document.querySelector("dialog[open] form");
    form.elements.identity.value = identity;
    form.requestSubmit();
  }, user);
  await switchUser("empty-desk");
  assert.equal(await page.textContent("#new-alert"), "");
  assert.equal(await page.locator(".fresh-alert").count(), 0);
  assert.equal(await page.inputValue("#search"), "");
  assert.doesNotMatch(await page.textContent("#symbol-filter"), /EVAL:/);
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  await page.route(base + rules, async route => {
    const response = await route.fetch();
    await gate;
    await route.fulfill({ response });
  }, { times: 1 });
  const delayed = page.waitForRequest(base + rules);
  await switchUser(owner);
  assert.equal(await (await delayed).headerValue("if-none-match"), null);
  await switchUser("empty-desk");
  await page.waitForSelector(".empty-rules");
  const settled = page.waitForResponse(base + rules);
  release();
  await settled;
  await page.waitForLoadState("networkidle");
  assert.equal(await page.textContent("#user-id"), "empty-desk");
  assert.equal(await page.locator(".rule, .event, #rule-pages:visible").count(), 0);
  await switchUser(owner);
  await page.waitForSelector("#rule-pages");
  assert.equal(await page.textContent("#rule-range"), "1–100 of 3,001");
  await page.click("#last-rules");
  await page.click(".rule");
  await page.click("#delete");
  await page.click("dialog .destroy");
  await page.waitForSelector('dialog[open]', { state: "hidden" });
  assert.equal(await page.textContent("#rule-range"), "2,901–3,000 of 3,000");
  assert.deepEqual(errors, []);
  console.log(`UI scale passed: ${expected.length} rules, ${sample.peak} mounted, ${sample.costs.length} page changes, max click + layout ${Math.max(...sample.costs).toFixed(1)} ms`);
}

async function run() {
  const expected = await seed();
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  try { await exercise(browser, expected); } finally { await browser.close(); }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
