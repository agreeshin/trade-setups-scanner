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
  let posts = 0;
  let pngPath;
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
      if (path === "/v1/settings/ui") return json({ value: { interface: { timezone: "UTC" }, replay: { symbols: "ABC" } } });
      if (path === "/v1/instruments") return json({ instruments: [{ id: 42, exchange: "bybit", category: "linear", symbol: "ABC", status: "Trading" }] });
    }
    const create = path === "/v1/optimization-studies" && method === "POST";
    if (create) posts++;
    if (create || (path === "/v1/optimization-drafts/triangles" && ["GET", "PUT"].includes(method))
      || (method === "GET" && (path + url.search === pngPath || path === "/v1/algorithms" || /^\/v1\/optimization-studies(?:\/\d+)?$/.test(path)))) {
      const response = await route.fetch({ url: api + path + url.search, headers: { ...request.headers(), "x-api-key": "fixture" }, maxRedirects: 0 });
      if (!response.ok()) errors.push(`${method} ${path}: ${response.status()}`);
      return route.fulfill({ response });
    }
    // Other algorithms' background controllers and the separate actualization service are out of scope.
    if (method !== "GET" || url.href.includes("triangles")) errors.push(`${method} ${path}${url.search}`);
    return route.fulfill({ status: 404, json: { error: "not_in_fixture" } });
  });

  const name = "Треугольники и вымпелы";
  const dialog = page.getByRole("dialog");
  const input = (label) => dialog.getByLabel(label, { exact: true });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const open = async () => {
    await page.getByRole("tab", { name, exact: true }).click();
    await expect(page.getByRole("tab", { name: /Live-сканирование/ })).toHaveCount(0);
    await button(`Запустить новое исследование ${name}`).click();
    await expect(button("Начать исследование")).toBeEnabled();
  };
  const catalog = page.waitForResponse(`${origin}/v1/algorithms?scope=manual`);
  await page.goto(`${origin}/algorithms`);
  const algorithm = (await (await catalog).json()).algorithms.find((item) => item.id === "triangles");
  assert.equal(algorithm.manualOnly, true);
  assert.equal(algorithm.fields.length, 40);
  await open();
  for (const { label } of algorithm.fields) {
    await expect(input(`Baseline: ${label}`)).toHaveCount(1);
    await expect(input(`Подбирать: ${label}`)).toHaveCount(1);
  }
  const values = { atrPeriod: 2, leftBars: 1, rightBars: 1, minHeightAtr: 1, minWaveAtr: 0.2, breakoutAtr: 0, minCompressionPct: 20 };
  for (const { key, label } of algorithm.fields) {
    if (Object.hasOwn(values, key)) await input(`Baseline: ${label}`).fill(String(values[key]));
  }
  const frames = "Baseline: Таймфреймы в порядке приоритета";
  for (const tf of ["1m", "2m"]) await button(`${frames}: добавить ${tf}`).click();
  for (const tf of algorithm.params.timeframes) await button(`${frames}: удалить ${tf}`).click();
  await button(`${frames}: 2m выше`).click();
  await input("Направление сделки").selectOption("long");
  await input("Начало периода сигналов").fill("1970-01-01T00:12");
  await input("Конец периода сигналов").fill("1970-01-01T00:13");
  await input("Горизонт сделки, мин (фиксирован)").fill("2");
  await input("Минимум сетапов в день").fill("0");
  await input("Уровни TP, %").fill("5, 10");
  await input("Уровни SL, %").fill("5, 10");
  for (const label of ["Кластеризация", "Разрыв кластера, мин", "Гейт цены, %"]) await input(`Подбирать: ${label}`).uncheck();
  await input("Значения: Time-shift, мин").fill("0, 1");
  await input("Бюджет trials").fill("2");
  const saved = page.waitForResponse((response) => response.url().endsWith("/v1/optimization-drafts/triangles")
    && response.request().method() === "PUT" && response.request().postDataJSON().value.shared.scope.maxTrials === "2");
  await input("Бюджет trials").blur();
  const draft = await saved;
  assert.equal(draft.status(), 200, (await draft.json()).error);
  await page.reload();
  await open();
  await expect(input("Направление сделки")).toHaveValue("long");
  await expect(input(frames).getByText("1. 2m", { exact: true })).toBeVisible();
  assert.equal(posts, 0);
  const created = page.waitForResponse((response) => response.url().endsWith("/v1/optimization-studies") && response.request().method() === "POST");
  await button("Начать исследование").click();
  const response = await created;
  const queued = await response.json();
  assert.equal(response.status(), 202, queued.error);
  assert.equal(queued.spec.algorithmId, "triangles");
  assert.deepEqual(queued.spec.algorithmParams, { ...algorithm.params, ...values, timeframes: ["2m", "1m"] });
  assert.deepEqual(queued.spec.analyticsSearch.timeShiftMinutes, [0, 1]);
  const score = dialog.getByRole("heading", { name: /^Лучший score:/ });
  await expect(score).toBeVisible({ timeout: 20000 });
  const winner = await score.innerText();
  await button("Закрыть").click();
  await button(`Результат исследования ${queued.id}`).click();
  await expect(dialog.getByText("Завершено", { exact: true })).toBeVisible();
  await expect(score).toHaveText(winner);
  await expect(dialog.getByRole("region", { name: "Полные параметры результата" })).toContainText('["2m","1m"]');
  // Closing the detail reactivates history. Wait for publication before that read.
  const detailPath = `/v1/optimization-studies/${queued.id}`;
  await expect.poll(() => page.evaluate(async (path) => {
    const { currentPresentation } = await (await fetch(path)).json();
    return currentPresentation.snapshot?.source ?? currentPresentation.reason;
  }, detailPath), { timeout: 10000 }).toBe("initial");
  await button("Закрыть").click();
  pngPath = `${detailPath}/presentation.png?revision=1`;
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
  assert.equal(posts, 1);
  assert.deepEqual(errors, []);
  console.log(`triangles: 40 fields, restored draft, study #${queued.id}, ${winner}, history OK, initial PNG 900x320`);
} finally {
  await browser?.close();
  await web.close();
}
