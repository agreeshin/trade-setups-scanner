// Invoked by triangle_browser_pg_http_manual against its disposable Rust server.
import assert from "node:assert/strict";
import { chromium, expect } from "@playwright/test";
import { createServer } from "vite";

const api = process.argv[2];
assert.match(api, /^http:\/\/127\.0\.0\.1:\d+$/);
const web = await createServer({ envFile: false, server: { host: "127.0.0.1", port: 0, hmr: false }, logLevel: "error" });
let browser;
try {
  await web.listen();
  const origin = new URL(web.resolvedUrls.local[0]).origin;
  browser = await chromium.launch();
  const page = await browser.newPage({ timezoneId: "UTC", serviceWorkers: "block" });
  page.setDefaultTimeout(10000);
  const errors = [];
  const posts = [];
  const sides = [
    { id: "triangles_bullish", direction: "long", symbol: "ABC", instrumentId: 42, frames: ["2m", "1m"] },
    { id: "triangles_bearish", direction: "short", symbol: "DEF", instrumentId: 43, frames: ["1m", "2m"] },
  ];
  let active;
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    const method = request.method();
    if (url.origin !== origin) { errors.push("external request"); return route.abort(); }
    if (!path.startsWith("/v1/")) return route.continue();
    const json = (body) => route.fulfill({ json: body });
    if (method === "GET") {
      if (path === "/v1/session") return json({ authenticated: true, expiresAt: Date.now() + 3600000 });
      if (path === "/v1/status") return json({ platform: "ready", marketData: "ready" });
    }
    const create = path === "/v1/optimization-studies" && method === "POST" && active
      && request.postDataJSON().algorithmId === active.id && request.postDataJSON().direction === active.direction
      && !posts.includes(active.id);
    if (create) posts.push(active.id);
    const update = method === "PUT" && active && (path === `/v1/optimization-drafts/${active.id}`
      || (path === "/v1/optimization-studies/actual/continuous" && url.searchParams.get("algorithmId") === active.id));
    const read = method === "GET" && (["/v1/algorithms", "/v1/instruments", "/v1/settings/ui", "/v1/continuous-studies",
      "/v1/adaptive-profiles", "/v1/optimization-studies/actual/continuous"].includes(path)
      || /^\/v1\/optimization-studies(?:\/\d+(?:\/actual|\/presentation\.png)?)?$/.test(path)
      || /^\/v1\/adaptive-live\/[^/]+\/permission$/.test(path)
      || sides.some(({ id }) => path === `/v1/optimization-drafts/${id}`));
    if (create || update || read) {
      const response = await route.fetch({ url: api + path + url.search, headers: { ...request.headers(), "x-api-key": "fixture" }, maxRedirects: 0 });
      if (!response.ok()) errors.push(`${method} ${path}: ${response.status()}`);
      return route.fulfill({ response });
    }
    if (method !== "GET" || url.href.includes("triangles")) errors.push(`${method} ${path}${url.search}`);
    return route.fulfill({ status: 404, json: { error: "not_in_fixture" } });
  });

  const catalog = page.waitForResponse(`${origin}/v1/algorithms?scope=manual`);
  await page.goto(`${origin}/algorithms`);
  const { algorithms } = await (await catalog).json();
  assert.ok(!algorithms.some(({ id }) => id === "triangles"));
  for (const side of sides) {
    active = side;
    await runSide(page, origin, algorithms.find(({ id }) => id === side.id), side, posts);
  }
  assert.deepEqual(posts, sides.map(({ id }) => id));
  assert.deepEqual(errors, []);
} finally {
  await browser?.close();
  await web.close();
}

async function runSide(page, origin, algorithm, { id, direction, symbol, instrumentId, frames }, posts) {
  assert.ok(algorithm, id);
  assert.deepEqual(algorithm.studyDirections, [direction]);
  assert.deepEqual(algorithm.liveSupport, { fixed: false, adaptive: true });
  assert.equal(algorithm.manualOnly, false);
  assert.equal(algorithm.manualSupported, true);
  assert.equal(algorithm.draftSupported, true);
  const name = algorithm.externalName ?? algorithm.name;
  const dialog = page.getByRole("dialog");
  const input = (label) => dialog.getByLabel(label, { exact: true });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const select = async () => {
    await page.getByRole("tab", { name, exact: true }).click();
    await expect(page.getByRole("tab", { name: /с гибкими параметрами/ })).toHaveAttribute("aria-selected", "true");
    await expect(page.getByRole("tab", { name: /с постоянными параметрами/ })).toHaveCount(0);
    await expect(button("Настроить непрерывное исследование")).toBeEnabled();
  };
  const instrument = dialog.getByRole("checkbox", { name: new RegExp(`^${symbol} `) });
  const open = async () => {
    await select();
    const instruments = page.waitForResponse(`${origin}/v1/instruments`);
    await button(`Запустить новое исследование ${name}`).click();
    const list = (await (await instruments).json()).instruments;
    assert.ok(list.some((item) => item.id === instrumentId && item.symbol === symbol && item.exchange === "bybit" && item.category === "linear"));
    await expect(button("Начать исследование")).toBeEnabled();
    await expect(input("Направление сделки")).toBeDisabled();
    await expect(input("Направление сделки")).toHaveValue(direction);
  };
  await open();
  await button("Убрать все").click();
  await instrument.check();
  const { groupTriangleParameters } = await web.ssrLoadModule('/src/lib/triangle-parameter-groups.ts');
  const { ungrouped, groups } = groupTriangleParameters(algorithm.fields, direction === 'long' ? 'bullish' : 'bearish');
  const fields = [...ungrouped, ...groups.flatMap(group => group.fields)];
  assert.equal(fields.length, algorithm.fields.length);
  for (const { label } of fields) {
    await expect(input(`Baseline: ${label}`)).toHaveCount(1);
    await expect(input(`Подбирать: ${label}`)).toHaveCount(1);
  }
  const values = { atrPeriod: 2, leftBars: 1, rightBars: 1, minHeightAtr: 1, minWaveAtr: 0.2, breakoutAtr: 0, minCompressionPct: 20 };
  for (const { key, label } of algorithm.fields) {
    if (Object.hasOwn(values, key)) await input(`Baseline: ${label}`).fill(String(values[key]));
  }
  const frameLabel = `Baseline: ${algorithm.fields.find(({ key }) => key === "timeframes").label}`;
  for (const tf of ["1m", "2m"]) if (!algorithm.params.timeframes.includes(tf)) await button(`${frameLabel}: добавить ${tf}`).click();
  for (const tf of algorithm.params.timeframes) if (!frames.includes(tf)) await button(`${frameLabel}: удалить ${tf}`).click();
  const up = button(`${frameLabel}: ${frames[0]} выше`);
  if (await up.isEnabled()) await up.click();
  await input("Начало периода сигналов").fill("1970-01-01T00:12");
  await input("Конец периода сигналов").fill("1970-01-01T00:13");
  await input("Горизонт сделки, мин (фиксирован)").fill("2");
  await input("Минимум сетапов в день").fill("0");
  await input("Уровни TP, %").fill("5, 10");
  await input("Уровни SL, %").fill("5, 10");
  for (const label of ["Кластеризация", "Разрыв кластера, мин", "Гейт цены, %"]) await input(`Подбирать: ${label}`).uncheck();
  await input("Значения: Time-shift, мин").fill("0, 1");
  await input("Бюджет trials").fill("2");
  const saved = page.waitForResponse((response) => response.url().endsWith(`/v1/optimization-drafts/${id}`)
    && response.request().method() === "PUT" && response.request().postDataJSON().value.shared.scope.maxTrials === "2");
  await input("Бюджет trials").blur();
  const draft = await saved;
  assert.equal(draft.status(), 200, (await draft.json()).error);
  assert.equal(draft.request().postDataJSON().value.shared.scope.direction, direction);
  await page.reload();
  await open();
  await expect(instrument).toBeChecked();
  await expect(input("Бюджет trials")).toHaveValue("2");
  await expect(input(frameLabel).getByText(`1. ${frames[0]}`, { exact: true })).toBeVisible();
  assert.ok(!posts.includes(id));
  const created = page.waitForResponse((response) => response.url().endsWith("/v1/optimization-studies") && response.request().method() === "POST");
  await button("Начать исследование").click();
  const response = await created;
  const queued = await response.json();
  assert.equal(response.status(), 202, queued.error);
  assert.equal(queued.spec.algorithmId, id);
  assert.equal(queued.spec.direction, direction);
  assert.equal(queued.spec.maxTrials, 2);
  assert.deepEqual([queued.spec.fromUnix, queued.spec.toUnix], [720, 780]);
  assert.deepEqual(queued.spec.instruments, [{ exchange: "bybit", category: "linear", symbol }]);
  assert.deepEqual(queued.spec.algorithmParams, { ...algorithm.params, ...values, timeframes: frames });
  assert.deepEqual(queued.spec.analyticsSearch.timeShiftMinutes, [0, 1]);
  const score = dialog.getByRole("heading", { name: /^Лучший score:/ });
  await expect(score).toBeVisible({ timeout: 20000 });
  const winner = await score.innerText();
  await button("Закрыть").click();
  const detailPath = `/v1/optimization-studies/${queued.id}`;
  const actual = page.waitForResponse((r) => r.url().startsWith(`${origin}${detailPath}/actual?`) && r.request().method() === "GET");
  await button(`Результат исследования ${queued.id}`).click();
  const report = await (await actual).json();
  assert.equal(report.studyId, queued.id);
  assert.equal(report.originalReport.researchPeriodEndUnix, 780);
  await expect(dialog.getByText(/Дневная группировка: UTC/)).toBeVisible();
  await expect(dialog.getByText("Завершено", { exact: true })).toBeVisible();
  await expect(score).toHaveText(winner);
  await expect(dialog.getByRole("region", { name: "Полные параметры результата" })).toContainText(JSON.stringify(frames));
  // Closing the detail reactivates history. Wait for publication before that read.
  await expect.poll(() => page.evaluate(async (path) => {
    const { status, spec, result, currentPresentation } = await (await fetch(path)).json();
    return [status, spec.algorithmId, spec.direction, result?.progress.evaluatedCandidates, currentPresentation.snapshot?.source];
  }, detailPath), { timeout: 10000 }).toEqual(["completed", id, direction, 2, "initial"]);
  await button("Закрыть").click();
  const pngPath = `${detailPath}/presentation.png?revision=1`;
  const [png] = await Promise.all([
    page.waitForResponse(`${origin}${pngPath}`),
    button(`График PNG исследования ${queued.id}`).click(),
  ]);
  assert.equal(png.status(), 200);
  assert.equal(png.headers()["content-type"], "image/png");
  await expect(dialog.getByText("Исходные данные исследования", { exact: true })).toBeVisible();
  const image = dialog.getByRole("img", { name: `Сохранённый график матожидания исследования ${queued.id}, ревизия 1`, exact: true });
  assert.deepEqual(await image.evaluate(async (img) => {
    await img.decode();
    return [img.naturalWidth, img.naturalHeight];
  }), [900, 320]);
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  assert.equal(algorithm.actualRefreshSupported, true);
  const control = page.getByRole("switch", { name: "Включить непрерывный пересчёт факт матожидания", exact: true });
  await expect(control).toBeEnabled();
  const initial = await control.isChecked();
  const endpoint = `${origin}/v1/optimization-studies/actual/continuous?algorithmId=${id}`;
  for (const enabled of [!initial, initial]) {
    const [updated] = await Promise.all([
      page.waitForResponse((r) => r.url() === endpoint && r.request().method() === "PUT"), control.click(),
    ]);
    assert.equal(updated.status(), 200);
    const state = await updated.json();
    assert.equal(state.algorithmId, id);
    assert.equal(state.enabled, enabled);
    await expect(control).toBeChecked({ checked: enabled });
    await expect(control).toBeEnabled();
  }
  console.log(`${id}: ${direction} ${symbol}, ${algorithm.fields.length} fields, restored draft, study #${queued.id}, 2 trials, ${winner}, history, actual, automatic settings and initial PNG 900x320 OK`);
}
