import { expect, test } from "@playwright/test";
import { readFile } from "node:fs/promises";
test.beforeEach(async ({ page }) => {
  await page.emulateMedia({ colorScheme: "dark" });
  await page.route("**/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/v1/session") return route.fulfill({ json: { authenticated: true, expiresAt: Date.now() + 3600000 } });
    if (path === "/v1/status") return route.fulfill({ json: { platform: "ready", marketData: "not_ready" } });
    if (path === "/v1/instruments") return route.fulfill({ json: { instruments: [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }] } });
    if (path === "/v1/algorithms") return route.fulfill({ json: { algorithms: [{ id: "price_volume_spike", name: "Рост цены и объёма", version: "1", description: "Общие настройки", params: {}, fields: [], enabled: true }] } });
    if (path === "/v1/settings/ui") return route.fulfill({ json: { value: {} } });
    if (path === "/v1/setups") return route.fulfill({ json: { setups: [], offset: 0, limit: 25, total: 0, snapshotId: 0 } });
    if (path === "/v1/setups/outcomes/refresh") return route.fulfill({ json: { snapshotId: 0, observedThroughUnix: 200, processed: 0, computed: 0, updated: 0, nextCursor: null } });
    if (path === "/v1/replay-runs") return route.fulfill({ json: { runs: [] } });
    if (path === "/v1/history/backfill-jobs") return route.fulfill({ json: { jobs: [] } });
    if (path === "/v1/history/collection-targets") return route.fulfill({ json: { targets: [] } });
    if (path === "/v1/history/instruments/1/coverage") return route.fulfill({ json: { instrumentId: 1, firstMinuteUnix: null, lastMinuteUnix: null, totalCandles: 0, intervals: [], gaps: [] } });
    return route.fulfill({ status: 503, json: { error: "fixture unavailable" } });
  });
});
test.describe("application smoke", () => {
  test("new snapshot distinguishes a triangle from the previous minute on the same instrument", async ({ page }) => {
    await page.setViewportSize({ width: 1440, height: 1080 });
    const old = { id: 41, exchange: "bybit", category: "linear", symbol: "BTCUSDT", algorithmId: "triangles_bullish",
      algorithmVersion: "2", openTimeUnix: 1_700_000_040, closeTimeUnix: 1_700_000_100, closePrice: "100" };
    const next = { ...old, id: 42, openTimeUnix: old.closeTimeUnix, closeTimeUnix: old.closeTimeUnix + 60 };
    let rows = [old];
    await page.route("**/v1/setups?*", route => route.fulfill({ json: {
      setups: rows, offset: 0, limit: 25, total: rows.length, snapshotId: rows[0]!.id,
    } }));
    await page.goto("/setups");
    const history = page.getByRole("region", { name: "История сохранённых сетапов" });
    const signal = (id: number) => history.locator(`tbody tr:has(#setup-details-${id})`).getByText(old.symbol, { exact: true });
    await expect(signal(old.id)).toBeVisible();
    await expect(signal(next.id)).toHaveCount(0);
    rows = [next, old];
    await page.addInitScript(({ id, symbol }) => {
      performance.setResourceTimingBufferSize(2000);
      const observe = () => {
        const row = document.getElementById(`setup-details-${id}`)?.closest("tr");
        const cell = Array.from(row?.cells ?? []).find(c => c.textContent === symbol);
        if (cell && document.visibilityState === "visible") {
          const box = cell.getBoundingClientRect();
          if (document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2)?.closest("td") === cell) {
            performance.mark("triangle-visible");
            return;
          }
        }
        requestAnimationFrame(observe);
      };
      requestAnimationFrame(observe);
    }, { id: next.id, symbol: next.symbol });
    await page.reload();
    await expect(signal(next.id)).toBeInViewport();
    await expect(signal(next.id)).toBeVisible();
    await expect(signal(old.id)).toBeVisible();
    await page.waitForFunction(() => performance.getEntriesByName("triangle-visible").length > 0);
    const elapsed = await page.evaluate(() => {
      const visible = performance.getEntriesByName("triangle-visible")[0]!.startTime;
      const requests = performance.getEntriesByType("resource").filter(entry =>
        new URL(entry.name).pathname === "/v1/setups" && entry.startTime <= visible);
      if (requests.length !== 1) throw new Error(`Ambiguous snapshot: ${requests.length} requests`);
      return visible - requests[0]!.startTime;
    });
    test.info().annotations.push({ type: "snapshot-to-visible-ms", description: elapsed.toFixed(1) });
  });

  test("live CSV is downloaded by the browser without a fetch Blob", async ({ page }) => {
    const csv = "exchange,category,symbol,algorithmId,algorithmVersion,openTimeUnix,closeTimeUnix,closePrice\r\nbybit,linear,BTCUSDT,price_volume_spike,1.1.1,100,160,0.000000000123456789\r\n";
    let resourceType: string | undefined;
    await page.route("**/v1/export/setups.csv", async (route) => {
      resourceType = route.request().resourceType();
      await route.fulfill({ contentType: "text/csv; charset=utf-8", headers: { "content-disposition": 'attachment; filename="live-setups.csv"' }, body: csv });
    });
    await page.goto("/setups");
    const downloaded = page.waitForEvent("download");
    await page.getByRole("link", { name: "Экспорт CSV (без фильтра)" }).click();
    const download = await downloaded;
    expect(await download.failure()).toBeNull();
    expect(download.suggestedFilename()).toBe("live-setups.csv");
    const path = await download.path();
    expect(path).not.toBeNull();
    expect(await readFile(path, "utf8")).toBe(csv);
    expect(resourceType).toBe("document");
    await expect(page.getByRole("region", { name: "Сетапы", exact: true })).toBeVisible();
  });

  test("live feed searches older records and requests bounded server pages", async ({ page }) => {
    let unavailable = false;
    const queries: URLSearchParams[] = [];
    await page.route(/\/v1\/setups\/outcomes\/refresh(\?|$)/, (route) => route.fulfill({ json: {
      snapshotId: 601, observedThroughUnix: 1_700_086_400, processed: 1, computed: 0, updated: 1, nextCursor: null,
    } }));
    await page.route("**/v1/setups?*", async (route) => {
      if (unavailable) return route.fulfill({ status: 503, json: { error: "unavailable" } });
      const query = new URL(route.request().url()).searchParams;
      queries.push(query);
      const offset = Number(query.get("offset"));
      const limit = Number(query.get("limit"));
      const rows = Array.from({ length: 601 }, (_, index) => ({ id: index + 1, exchange: "bybit", category: "linear",
        symbol: index === 600 ? "ARCHIVEUSDT" : `BTC${index}USDT`, algorithmId: "price_volume_spike",
        openTimeUnix: 1700000000, closeTimeUnix: 1700000060, closePrice: "0.000000001" }));
      const filtered = rows.filter((row) => row.symbol.includes(query.get("q") ?? ""));
      await route.fulfill({ json: { setups: filtered.slice(offset, offset + limit), offset, limit, total: filtered.length, snapshotId: 601 } });
    });
    await page.setViewportSize({ width: 375, height: 812 });
    await page.goto("/setups");
    const history = page.getByRole("region", { name: "История сохранённых сетапов" });
    await expect(history.getByText("1 из 25", { exact: true })).toBeVisible();
    await expect(history.getByRole("heading")).toContainText("Найдено: 601");
    await expect(history.locator("tbody tr")).toHaveCount(25);
    await expect(history.getByRole("button", { name: "Назад", exact: true })).toHaveText("");
    await history.getByRole("button", { name: "Далее", exact: true }).click();
    await expect(history.getByText("2 из 25", { exact: true })).toBeVisible();
    expect(queries.at(-1)?.get("snapshotId")).toBe("601");
    await history.getByRole("combobox", { name: "Страница" }).selectOption("25");
    await expect(history.getByText("25 из 25", { exact: true })).toBeVisible();
    expect(queries.at(-1)?.get("offset")).toBe("600");
    await history.getByRole("combobox", { name: "Страница" }).selectOption("1");
    await expect(history.getByText("1 из 25", { exact: true })).toBeVisible();
    expect(queries.at(-1)?.get("offset")).toBe("0");
    await page.getByLabel("Инструмент, биржа или алгоритм").fill("ARCHIVE");
    await expect(history.getByRole("button", { name: "Открыть график ARCHIVEUSDT", exact: true })).toBeVisible();
    await expect(history.getByText("1 из 1", { exact: true })).toBeVisible();
    await expect(history.getByRole("combobox", { name: "Страница" })).toBeDisabled();
    await expect(history.getByRole("heading")).toContainText("Найдено: 1");
    expect(queries.at(-1)?.has("snapshotId")).toBe(false);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    unavailable = true;
    await page.getByRole("button", { name: "Обновить результаты сетапов", exact: true }).click();
    await expect(history.getByRole("alert")).toContainText("503");
    await expect(history.getByRole("alert")).toContainText("Показан последний подтверждённый список.");
    await expect(history.getByRole("button", { name: "Открыть график ARCHIVEUSDT", exact: true })).toBeVisible();
    await expect(page.getByText("Сетапы не найдены.", { exact: true })).toHaveCount(0);
    unavailable = false;
    await page.getByRole("button", { name: "Обновить результаты сетапов", exact: true }).click();
    await expect(history.getByRole("alert")).toHaveCount(0);
    await expect(history.getByRole("button", { name: "Открыть график ARCHIVEUSDT", exact: true })).toBeVisible();
  });

  test("theme preference supports system changes, explicit override and reload", async ({ page }) => {
    await page.emulateMedia({ colorScheme: "light" });
    await page.goto("/");
    const html = page.locator("html");
    const theme = page.getByRole("combobox", { name: "Тема интерфейса" });
    const surface = page.locator('[data-slot="app-surface"]');
    await expect(theme).toHaveValue("system");
    await expect(html).toHaveAttribute("data-theme", "system");
    await expect(surface).toHaveCSS("background-color", "rgb(251, 251, 253)");
    await page.emulateMedia({ colorScheme: "dark" });
    await expect(surface).toHaveCSS("background-color", "rgb(18, 19, 20)");
    await theme.selectOption("light");
    await expect(html).toHaveAttribute("data-theme", "light");
    await expect(surface).toHaveCSS("background-color", "rgb(251, 251, 253)");
    await page.reload();
    await expect(theme).toHaveValue("light");
    await expect(surface).toHaveCSS("background-color", "rgb(251, 251, 253)");
    await theme.selectOption("dark");
    await page.emulateMedia({ colorScheme: "light" });
    await expect(surface).toHaveCSS("background-color", "rgb(18, 19, 20)");
    await theme.selectOption("system");
    await expect(html).toHaveAttribute("data-theme", "system");
    await expect(surface).toHaveCSS("background-color", "rgb(251, 251, 253)");
    await page.reload();
    await expect(theme).toHaveValue("system");
    await page.getByRole("link", { name: "Настройки", exact: true }).click();
    for (const width of [375, 1440]) {
      await page.setViewportSize({ width, height: 900 });
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
      await page.screenshot({ path: test.info().outputPath(`light-${width}.png`) });
    }
  });

  test("theme works on login when storage is denied", async ({ page }) => {
    await page.addInitScript(() => {
      Object.defineProperty(window, "localStorage", { get() { throw new DOMException("Storage denied", "SecurityError"); } });
    });
    await page.route("**/v1/session", (route) => route.fulfill({ status: 401, json: { error: "unauthorized" } }));
    await page.setViewportSize({ width: 375, height: 812 });
    await page.goto("/");
    await expect(page.getByRole("heading", { name: "Вход в платформу" })).toBeVisible();
    const theme = page.getByRole("combobox", { name: "Тема интерфейса" });
    await expect(theme).toHaveValue("system");
    await theme.selectOption("light");
    await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
    await expect(page.locator('[data-slot="app-surface"]')).toHaveCSS("background-color", "rgb(251, 251, 253)");
    await expect(page.locator('[data-slot="select-wrapper"]').filter({ has: theme }).locator('[data-slot="select-trigger"]')).toHaveCSS("background-color", "rgb(251, 251, 253)");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.screenshot({ path: test.info().outputPath("light-login-mobile.png") });
  });

  test("shared terminal theme keeps decoration subdued and navigation accessible", async ({ page }) => {
    await page.goto("/");
    const surface = page.locator('[data-slot="app-surface"]');
    await expect(surface).toHaveCSS("background-color", "rgb(18, 19, 20)");
    await expect(page.locator('[data-slot="ambient"]')).toHaveCount(0);
    await expect(page.locator('[data-slot="page-card"]')).toBeVisible();
    const nav = page.getByRole("navigation", { name: "Основная навигация" });
    await expect(nav.locator("a button")).toHaveCount(0);
    await expect(nav.getByRole("link", { name: "График", exact: true })).toHaveAttribute("aria-current", "page");
    await expect(nav.getByRole("link", { name: "Обзор", exact: true })).toHaveCount(0);
    const settings = nav.getByRole("link", { name: "Настройки", exact: true });
    await settings.focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(/\/settings$/);
    await expect(settings).toHaveAttribute("aria-current", "page");
    for (const width of [375, 768, 1440]) {
      await page.setViewportSize({ width, height: 900 });
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
      await page.screenshot({ path: test.info().outputPath(`theme-${width}.png`) });
    }
  });

  test("shared Select searches literally without side effects and commits only changed Analytics sets in both themes and viewports", async ({ page }) => {
    test.setTimeout(90_000);
    const sets = ["Alpha [1]", "Beta [2]", "Gamma [3]"].map((label, index) => ({
      setId: `run-${index + 1}`, kind: "run", numericId: index + 1, label,
      algorithmId: "price_volume_spike", algorithmVersion: "1", params: {},
      exchange: "bybit", category: "linear", symbol: "BTCUSDT", setupCount: 1,
      fromUnix: 1_700_000_000, toUnix: 1_700_086_400, createdAt: "2024-01-15T00:00:00Z",
    }));
    const effects: { method: string; path: string; body: unknown }[] = [];
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.route("**/v1/**", async (route) => {
      const request = route.request();
      const path = new URL(request.url()).pathname;
      const method = request.method();
      const calculates = path.startsWith("/v1/analytics/") && !["/v1/analytics/sets", "/v1/analytics/months", "/v1/analytics/cache/summary"].includes(path);
      if (method !== "GET" || calculates) effects.push({ method, path, body: request.postDataJSON() as unknown });
      if (path === "/v1/settings/web-analytics") return route.fulfill({ json: { settings: method === "GET" ? { setId: "run-1", autoCalc: false, trendMode: "mean" } : request.postDataJSON() as unknown } });
      if (path === "/v1/analytics/sets") return route.fulfill({ json: { sets } });
      if (path === "/v1/analytics/months") return route.fulfill({ json: { months: ["2023-11"] } });
      if (path === "/v1/analytics/cache/summary") return route.fulfill({ json: { tables: [], total: 0 } });
      return route.fallback();
    });
    for (const colorScheme of ["dark", "light"] as const) {
      for (const width of [1440, 375]) {
        effects.length = 0;
        await page.emulateMedia({ colorScheme });
        await page.setViewportSize({ width, height: 900 });
        await page.goto("/analytics");
        const select = page.getByRole("combobox", { name: "Набор сетапов", exact: true });
        await expect(select).toHaveValue("run-1");
        await expect(select).toBeEnabled();
        await select.focus();
        await page.keyboard.press("ArrowDown");
        const popup = page.locator('[data-slot="select-content"]');
        const list = page.getByRole("listbox");
        const search = page.getByRole("searchbox", { name: "Поиск по вариантам" });
        await expect(search).toBeFocused();
        await expect(list.getByRole("option")).toHaveCount(3);
        await expect(popup).toHaveCSS("border-radius", "16px");
        await expect(popup).toHaveCSS("background-color", colorScheme === "dark" ? "rgb(22, 23, 26)" : "rgb(255, 255, 255)");
        await expect(popup).toHaveCSS("color", colorScheme === "dark" ? "rgb(236, 238, 240)" : "rgb(32, 35, 41)");
        const selected = list.getByRole("option", { name: "Alpha [1]", exact: true });
        await expect(selected).toHaveAttribute("aria-selected", "true");
        await expect(selected).toHaveClass(/data-\[selected=true\]:bg-ambient-violet\/25/);
        await expect(selected).not.toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
        const bounds = await popup.boundingBox();
        expect(bounds).not.toBeNull();
        expect(bounds!.x).toBeGreaterThanOrEqual(0);
        expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(width);
        expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
        await page.screenshot({ path: test.info().outputPath(`select-${colorScheme}-${width}.png`) });
        await search.fill("bEtA [2]");
        await expect(list.getByRole("option")).toHaveCount(1);
        await expect(list.getByRole("option", { name: "Beta [2]", exact: true })).toBeVisible();
        await expect(select).toHaveValue("run-1");
        await search.fill(".*");
        await expect(list.getByRole("option")).toHaveCount(0);
        await expect(popup.getByText("Ничего не найдено", { exact: true })).toBeVisible();
        // Observe beyond the 800ms settings debounce: filtering must not save or calculate.
        await page.waitForTimeout(1000);
        expect(effects).toEqual([]);
        await page.keyboard.press("Escape");
        await expect(popup).toHaveCount(0);
        await expect(select).toBeFocused();
        await expect(select).toHaveValue("run-1");
        await page.keyboard.press("Enter");
        await expect(search).toBeFocused();
        await expect(search).toHaveValue("");
        await page.keyboard.press("Enter");
        await expect(popup).toHaveCount(0);
        await page.waitForTimeout(1000);
        expect(effects).toEqual([]);
        await page.keyboard.press("Enter");
        await expect(search).toBeFocused();
        await page.keyboard.press("ArrowDown");
        await page.keyboard.press("Enter");
        await expect(select).toHaveValue("run-2");
        await expect(select).toBeFocused();
        await expect.poll(() => effects).toEqual([{ method: "PUT", path: "/v1/settings/web-analytics", body: expect.objectContaining({ setId: "run-2", autoCalc: false }) }]);
        await page.keyboard.press("Enter");
        await expect(search).toBeFocused();
        await page.keyboard.press("Enter");
        await expect(popup).toHaveCount(0);
        await page.waitForTimeout(1000);
        expect(effects).toHaveLength(1);
        expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
      }
    }
    expect(errors).toEqual([]);
  });

  test("login uses the same theme and library controls", async ({ page }) => {
    await page.route("**/v1/session", (route) => route.fulfill({ status: 401, json: { error: "unauthorized" } }));
    await page.setViewportSize({ width: 375, height: 812 });
    await page.goto("/");
    await expect(page.getByRole("heading", { name: "Вход в платформу" })).toBeVisible();
    await expect(page.locator('[data-slot="app-surface"]')).toHaveCSS("background-color", "rgb(18, 19, 20)");
    await expect(page.getByLabel("API-ключ", { exact: true })).toHaveAttribute("data-slot", "input");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.screenshot({ path: test.info().outputPath("login-mobile.png") });
  });

  test("root route opens the chart instead of the removed overview page", async ({ page }) => {
    await page.goto("/");
    await expect(page).toHaveURL(/\/chart$/);
    await expect(page.getByRole("link", { name: "График", exact: true })).toHaveAttribute("aria-current", "page");
    await expect(page.getByRole("link", { name: "Обзор", exact: true })).toHaveCount(0);
    await expect(page.getByText("Сервис данных: не готов", { exact: true })).toBeVisible();
    await expect(page.getByRole("link", { name: "Настройки", exact: true })).toBeVisible();
  });
  test("navigation leads to the settings page", async ({ page }) => {
    await page.goto("/");
    await page.getByRole("link", { name: "Настройки", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Настройки" })).toBeVisible();
    await expect(page).toHaveURL(/\/settings$/);
  });

  test("setups page shows an explicit degraded or empty state", async ({ page }) => {
    await page.goto("/setups");
    await expect(page.getByRole("heading", { name: "Сетапы" })).toBeVisible();
    await expect(page.getByText("Сетапы не найдены.")).toBeVisible();
  });

  test("runs page shows the launch form", async ({ page }) => {
    await page.goto("/runs");
    await expect(page.getByRole("heading", { name: "Исторические запуски" })).toBeVisible();
    await expect(page.getByRole("button", { name: "Проверить данные" })).toBeVisible();
  });

  test("mobile history shows explicit empty coverage without automatic jobs", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    const writes: string[] = [];
    page.on("request", (request) => { if (request.method() !== "GET") writes.push(request.url()); });
    await page.goto("/");
    await page.getByRole("link", { name: "История и сбор", exact: true }).click();
    await expect(page).toHaveURL(/\/history$/);
    await page.getByRole("tab", { name: "Текущий сбор свечей" }).click();
    await page.getByLabel("Инструмент БД").selectOption("1");
    await expect(page.getByText("В БД нет свечей этого инструмента.")).toBeVisible();
    await page.getByRole("tab", { name: "Задания загрузки" }).click();
    await expect(page.getByText("Заданий загрузки пока нет.")).toBeVisible();
    expect(writes).toEqual([]);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  });

  test("mobile replay form validates dates and submits the selected algorithm", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/runs");
    // Instruments live behind a status line; the picker itself opens in a dialog that must fit the narrow screen.
    await expect(page.getByText("Выбрано: 1 из 1.")).toBeVisible();
    await page.getByRole("button", { name: "Выбрать инструменты", exact: true }).click();
    const picker = page.getByRole("dialog");
    await expect(picker.getByRole("checkbox", { name: "BTCUSDT (Trading)" })).toBeChecked();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await picker.getByRole("button", { name: "Закрыть", exact: true }).click();
    await expect(picker).toHaveCount(0);
    await page.getByLabel("Начало", { exact: true }).fill("2026-10-10T13:00");
    await page.getByLabel("Конец", { exact: true }).fill("2026-10-10T12:00");
    await page.getByRole("button", { name: "Проверить данные", exact: true }).click();
    await expect(page.getByRole("alert")).toContainText("конец диапазона должен быть позже начала");
    await page.getByLabel("Конец", { exact: true }).fill("2026-10-10T14:00");
    const request = page.waitForRequest((candidate) => candidate.url().endsWith("/v1/replay-runs") && candidate.method() === "POST");
    await page.route("**/v1/replay-preflight", async (route) => { const body = route.request().postDataJSON() as Record<string, unknown>; await route.fulfill({ json: { checkedAt: "2026-10-10T10:00:00Z", algorithmVersion: "1", requiredHistoryMinutes: 43200, canRun: true, request: { ...body, algorithmVersion: "1", params: { priceGrowthPct: "12" }, async: true }, results: [] } }); });
    await page.getByRole("button", { name: "Проверить данные", exact: true }).click();
    await page.getByRole("button", { name: "Запустить проверенный расчёт", exact: true }).click();
    const body: unknown = (await request).postDataJSON();
    expect(body).toMatchObject({ async: true, algorithmId: "price_volume_spike", instruments: [{ symbol: "BTCUSDT" }] });
    await expect(page.getByRole("status")).toContainText("Запрос запуска принят");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  });
});
