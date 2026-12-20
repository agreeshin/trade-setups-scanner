import { expect, test, type Locator, type Page } from "@playwright/test";
import { algorithmParameterLabel } from "../src/lib/algorithm-parameters";
import { resistanceAlgorithm } from "../test/resistance-algorithm-fixture";
import { resistanceManualStudy } from "../test/resistance-manual-result-fixture";
import { resistanceContinuousStudy } from "../test/resistance-continuous-result-fixture";
import { actualContinuousFixture, studyActualFixture } from "../test/study-actual-fixture";
import type { ContinuousConfig, ContinuousProcess } from "../src/lib/continuous-api";
import type { OptimizationSpec, OptimizationStudy } from "../src/lib/optimization-api";

// Isolated mock-browser acceptance only. These fixtures do not open the native
// registry, execute research or prove the Manual presentation/Adaptive bridges.
async function fixture(page: Page, baseURL: string, initialStudies: OptimizationStudy[] = []) {
  const state = { draft: null as unknown, manual: null as OptimizationSpec | null,
    continuous: null as ContinuousConfig | null, studies: structuredClone(initialStudies),
    calls: [] as { path: string; method: string }[], blocked: [] as string[], errors: [] as string[] };
  page.on("pageerror", (error) => state.errors.push(error.message));
  await page.route("**/*", async (route) => {
    const request = route.request(); const url = new URL(request.url());
    if (url.origin !== new URL(baseURL).origin) { state.blocked.push(request.url()); return route.abort(); }
    if (!url.pathname.startsWith("/v1/")) return route.continue();
    const path = url.pathname; const method = request.method();
    if (state.calls.length >= 512) throw new Error("Native acceptance request budget exceeded");
    state.calls.push({ path, method });
    const json = (body: unknown, status = 200) => route.fulfill({ json: body, status });
    const draftPath = "/v1/optimization-drafts/resistance_short";
    const continuousPath = "/v1/continuous-studies/resistance_short";
    if (method !== "GET" && !(method === "PUT" && [draftPath, continuousPath].includes(path))
      && !(method === "POST" && path === "/v1/optimization-studies")) {
      state.blocked.push(`${method} ${path}`); return json({ error: "isolated_mutation_blocked" }, 405);
    }
    if (path === "/v1/session") return json({ authenticated: true, expiresAt: Date.now() + 3600000 });
    if (path === "/v1/status") return json({ platform: "ready", marketData: "ready" });
    if (path === "/v1/algorithms") return json({ algorithms: [resistanceAlgorithm] });
    if (path === "/v1/instruments") return json({ instruments: [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }] });
    if (path === "/v1/settings/ui") return json({ value: { interface: { timezone: "UTC" }, replay: {
      symbols: "BTCUSDT", from: "2026-11-01T00:00", to: "2026-11-02T00:00" } } });
    if (path === draftPath) {
      if (method === "PUT") state.draft = (request.postDataJSON() as { value: unknown }).value;
      return json({ algorithmId: resistanceAlgorithm.id, value: state.draft });
    }
    const process = (): ContinuousProcess => ({ algorithmId: resistanceAlgorithm.id, status: "stopped", configRevision: state.continuous ? 1 : 0,
      config: state.continuous, activeStudyId: null, phase: null, error: null, slots: [] });
    if (path === continuousPath) {
      if (method === "PUT") state.continuous = request.postDataJSON() as ContinuousConfig;
      return json(process());
    }
    if (path === "/v1/continuous-studies") return json({ processes: [process()] });
    if (path === "/v1/adaptive-profiles") return json({ profiles: [], total: 0, offset: 0, limit: 50,
      limits: { totalProfiles: 50, runningProfiles: 30 }, blockedHandoffs: [] });
    if (path === "/v1/adaptive-live/resistance_short/permission") return json({ algorithmId: resistanceAlgorithm.id, enabled: false });
    if (path === "/v1/optimization-studies/actual/continuous") return json(actualContinuousFixture(resistanceAlgorithm.id));
    if (path === "/v1/optimization-studies") {
      if (method === "POST") {
        state.manual = request.postDataJSON() as OptimizationSpec;
        const study: OptimizationStudy = { ...resistanceManualStudy, id: 90, spec: state.manual, status: "queued", result: null,
          progress: { phase: "acquiring", evaluatedCandidates: 0, scorableCandidates: 0, maxTrials: state.manual.maxTrials, elapsedSeconds: 0, bestScore: null } };
        state.studies.unshift(study); return json(study, 202);
      }
      const limit = Number(url.searchParams.get("limit")); const offset = Number(url.searchParams.get("offset"));
      const studies = state.studies.slice(offset, offset + limit).map((study) => {
        const result = study.result;
        const summary: Record<string, unknown> = { ...study };
        delete summary.result; delete summary.events; delete summary.recommendedPair;
        const bestScore = result && "format" in result ? result.best?.objective_score ?? null : result?.best?.score ?? null;
        return { ...summary, bestScore, actual: studyActualFixture(study.id, { eligibility: { eligible: false, reason: "mock_presentation_bridge_unavailable" } }) };
      });
      return json({ studies, total: state.studies.length, limit, offset });
    }
    const detail = /^\/v1\/optimization-studies\/(\d+)$/.exec(path);
    if (detail) return json(state.studies.find((study) => study.id === Number(detail[1])));
    if (/^\/v1\/optimization-studies\/\d+\/actual$/.test(path)) return json({ error: "mock_presentation_bridge_unavailable" }, 404);
    return json({ error: "isolated_fixture_unavailable" }, 503);
  });
  return state;
}

test("triangle geometry v2 drafts survive reload without touching v1 or live", async ({ page, baseURL }) => {
  const state = await fixture(page, baseURL!);
  const fields = [
    ["multiScale", "Поиск на нескольких масштабах", true],
    ["useWicks", "Учитывать тени свечей", true],
    ["minAmplitudePct", "Минимальная амплитуда", 60],
    ["minWaveTransitions", "Минимум переходов между границами", 2],
    ["minQuality", "Минимальное качество", 0],
  ] as const;
  const geometryDraft = { version: "2", params: Object.fromEntries(fields.map(([key, , value]) => [key, value])),
    fields: fields.map(([key, label, value]) => ({ key, label, unit: "", type: typeof value === "boolean" ? "boolean" : "integer",
      optimization: { enabledByDefault: false, values: typeof value === "boolean" ? [true, false] : [value, value + 1] } })) };
  const cards = ["long", "short"].map((direction, i) => ({
    id: i ? "triangles_bearish" : "triangles_bullish", name: i ? "Медвежьи треугольники" : "Бычьи треугольники",
    version: "1", description: "", studyDirections: [direction], enabled: false, params: {}, fields: [], geometryDraft,
    liveSupport: { fixed: true, adaptive: true }, continuousSupported: true, manualSupported: true, draftSupported: true,
  }));
  const drafts = new Map<string, unknown>();
  await page.route(`${baseURL}/v1/**`, async route => {
    const request = route.request();
    const { pathname, search } = new URL(request.url());
    const card = cards.find(c => pathname === `/v1/optimization-drafts/${c.id}` && search === "?algorithmVersion=2");
    if (card && ["GET", "PUT"].includes(request.method())) {
      if (request.method() === "PUT") drafts.set(card.id, request.postDataJSON().value);
      return route.fulfill({ json: { algorithmId: card.id, value: drafts.get(card.id) ?? null } });
    }
    if (request.method() !== "GET") { state.blocked.push(pathname); return route.abort(); }
    if (pathname === "/v1/algorithms") return route.fulfill({ json: { algorithms: cards } });
    return route.fallback();
  });
  await page.goto("/algorithms");
  for (const restored of [false, true]) {
    if (restored) await page.reload();
    for (const [index, card] of cards.entries()) {
      await page.getByRole("tab", { name: card.name }).click();
      await page.getByRole("button", { name: /Настроить геометрию v2/ }).click();
      const dialog = page.getByRole("dialog", { name: /v2/ });
      await expect(dialog.getByLabel("Направление сделки")).toHaveValue(card.studyDirections[0]!);
      for (const [key, label, initial] of fields) {
        const input = dialog.getByLabel(`Baseline: ${label}`, { exact: true });
        await expect(input).toBeEnabled();
        if (typeof initial === "boolean") {
          if (!restored) await input.click();
          await expect(input).not.toBeChecked();
        } else {
          const value = String(initial + 3 + index);
          if (!restored) await input.fill(value);
          await expect(input, key).toHaveValue(value);
        }
      }
      await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
      await expect(dialog).toHaveCount(0);
      expect(drafts.get(card.id)).toMatchObject({ shared: { scope: { direction: card.studyDirections[0] } } });
    }
  }
  expect(state.blocked).toEqual([]);
  expect(state.errors).toEqual([]);
});

async function subsets(dialog: Locator, label: string, selected: string[]) {
  const group = dialog.getByRole("group", { name: label, exact: true });
  for (const option of await group.getByRole("checkbox").all()) {
    const name = await option.getAttribute("aria-label");
    await option.setChecked(selected.some((tf) => name === `${label}: ${tf}`));
  }
}

function valueAt(params: OptimizationSpec["algorithmParams"], pointer: string): unknown {
  let value: unknown = params;
  for (const key of pointer.slice(1).split("/")) value = (value as Record<string, unknown>)[key];
  return value;
}

async function restoredCoordinates(dialog: Locator) {
  for (const field of resistanceAlgorithm.fields) await expect(dialog.getByRole("checkbox", { name: `Подбирать: ${algorithmParameterLabel(field)}`, exact: true })).toBeChecked();
  await expect(dialog.getByLabel("Baseline: Требовать медвежью RSI-дивергенцию", { exact: true })).toHaveValue("false");
  await expect(dialog.getByRole("checkbox", { name: "Baseline: Периоды RSI-дивергенции (ANY): 1M", exact: true })).toBeChecked();
  await expect(dialog.getByRole("checkbox", { name: "Значения: Исходные периоды зон, набор 2: 1w", exact: true })).toBeChecked();
}

for (const viewport of [{ width: 1440, height: 960 }, { width: 375, height: 812 }]) {
  test(`native optimizer typed forms round trip all 16 coordinates ${viewport.width}px`, async ({ page, baseURL }, testInfo) => {
    test.setTimeout(120_000);
    await page.setViewportSize(viewport);
    const state = await fixture(page, baseURL!);
    await page.goto("/algorithms");
    await page.getByRole("button", { name: "Запустить новое исследование Resistance short", exact: true }).click();
    let dialog = page.getByRole("dialog", { name: "Оптимизация · Resistance short", exact: true });
    await expect(dialog.getByRole("button", { name: "Начать исследование", exact: true })).toBeEnabled();
    expect(resistanceAlgorithm.fields).toHaveLength(16);
    const expectedBaseline: Record<string, unknown> = {};
    const expectedSearch: Record<string, unknown> = {};
    for (const field of resistanceAlgorithm.fields) {
      const label = algorithmParameterLabel(field);
      await dialog.getByRole("checkbox", { name: `Подбирать: ${label}`, exact: true }).check();
      if (field.type === "timeframe_set") {
        const baseline = field.key === "imbalance.timeframes" ? ["15m", "2h"] : ["2m", "1M"];
        const choices = field.key === "imbalance.timeframes" ? [["15m", "2h"], ["1w"]] : [["2m", "1M"], ["1h"]];
        await subsets(dialog, `Baseline: ${label}`, baseline);
        await dialog.getByRole("button", { name: `Удалить: Значения: ${label}, набор 3`, exact: true }).click();
        for (const [index, choice] of choices.entries()) await subsets(dialog, `Значения: ${label}, набор ${index + 1}`, choice);
        expectedBaseline[field.key] = baseline; expectedSearch[field.key] = choices;
      } else {
        const baseline = field.type === "boolean" ? false : field.optimization!.values[1]!;
        if (field.type === "boolean") await dialog.getByLabel(`Baseline: ${label}`, { exact: true }).selectOption("false");
        else await dialog.getByLabel(`Baseline: ${label}`, { exact: true }).fill(String(baseline));
        await dialog.getByLabel(`Значения: ${label}`, { exact: true }).fill(field.optimization!.values.map(String).join(", "));
        expectedBaseline[field.key] = baseline; expectedSearch[field.key] = field.optimization!.values;
      }
    }
    await dialog.getByLabel("Начало периода сигналов", { exact: true }).fill("2026-11-01T00:00");
    await dialog.getByLabel("Конец периода сигналов", { exact: true }).fill("2026-11-02T00:00");
    await dialog.getByLabel("Зрелость (фиксирована)", { exact: true }).fill("0.4");
    await dialog.getByLabel("Минимум сетапов в день", { exact: true }).fill("0.6");
    await dialog.getByRole("button", { name: "Начать исследование", exact: true }).click();
    await expect.poll(() => state.manual).not.toBeNull();
    const manual = state.manual!;
    expect(manual.algorithmSearch).toEqual(expectedSearch);
    for (const field of resistanceAlgorithm.fields) expect(valueAt(manual.algorithmParams, field.pointer!)).toEqual(expectedBaseline[field.key]);
    expect(manual).toMatchObject({ direction: "short", setupMaturity: 0.4, minSetupsPerDay: 0.6,
      fromUnix: Date.parse("2026-11-01T00:00:00Z") / 1000, toUnix: Date.parse("2026-11-02T00:00:00Z") / 1000 });
    expect(state.blocked).toEqual([]);
    await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
    await expect.poll(() => state.draft).not.toBeNull();
    await page.reload();
    await page.getByRole("button", { name: "Запустить новое исследование Resistance short", exact: true }).click();
    dialog = page.getByRole("dialog", { name: "Оптимизация · Resistance short", exact: true });
    await expect(dialog.getByRole("button", { name: "Начать исследование", exact: true })).toBeEnabled();
    await restoredCoordinates(dialog);
    await expect(dialog.getByLabel("Зрелость (фиксирована)", { exact: true })).toHaveValue("0.4");
    await page.screenshot({ path: testInfo.outputPath(`manual-restored-${viewport.width}.png`) });
    await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
    await page.getByRole("button", { name: "Настроить непрерывное исследование", exact: true }).click();
    dialog = page.getByRole("dialog", { name: "Непрерывное исследование · Resistance short", exact: true });
    await expect(dialog.getByRole("button", { name: "Сохранить параметры", exact: true })).toBeEnabled();
    await restoredCoordinates(dialog);
    await expect(dialog.getByLabel("Направление сделки", { exact: true })).toBeDisabled();
    await expect(dialog.getByLabel("Зрелость (фиксирована)", { exact: true })).toBeDisabled();
    await dialog.getByLabel("Последние N дней", { exact: true }).fill("14.5");
    await dialog.getByLabel("Минимум сетапов в день — список профилей", { exact: true }).fill("0, 0.6, 4");
    await dialog.getByRole("button", { name: "Сохранить параметры", exact: true }).click();
    await expect.poll(() => state.continuous).not.toBeNull();
    expect(state.continuous!.study.algorithmParams).toEqual(manual.algorithmParams);
    expect(state.continuous!.study.algorithmSearch).toEqual(manual.algorithmSearch);
    expect(state.continuous).toMatchObject({ lookbackDays: 14.5, minSetupsPerDay: [0, 0.6, 4], adaptiveEnabled: false });
    for (const key of ["fromUnix", "toUnix", "setupMaturity", "minSetupsPerDay"]) expect(state.continuous!.study).not.toHaveProperty(key);
    await page.reload();
    await page.getByRole("button", { name: "Настроить непрерывное исследование", exact: true }).click();
    dialog = page.getByRole("dialog", { name: "Непрерывное исследование · Resistance short", exact: true });
    await expect(dialog.getByRole("button", { name: "Сохранить параметры", exact: true })).toBeEnabled();
    await restoredCoordinates(dialog);
    await expect(dialog.getByLabel("Последние N дней", { exact: true })).toHaveValue("14.5");
    await expect(dialog.getByLabel("Минимум сетапов в день — список профилей", { exact: true })).toHaveValue("0, 0.6, 4");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    expect(state.blocked).toEqual([]); expect(state.errors).toEqual([]);
    expect(state.calls.filter((call) => call.method === "POST")).toEqual([{ method: "POST", path: "/v1/optimization-studies" }]);
    await page.screenshot({ path: testInfo.outputPath(`continuous-restored-${viewport.width}.png`) });
    await testInfo.attach("native-form-mock-evidence", { contentType: "application/json", body: JSON.stringify({ viewport, coordinates: Object.keys(expectedSearch), manual, continuous: state.continuous, blocked: state.blocked, errors: state.errors, calls: state.calls }, null, 2) });
  });

  test(`native optimizer saved history objective original pair partial and unavailable ${viewport.width}px`, async ({ page, baseURL }, testInfo) => {
    const native: OptimizationStudy = { ...structuredClone(resistanceContinuousStudy),
      recommendedPair: { tpPct: 4, slPct: 2, meanR: -0.75, forecastR: 0.91, decisionR: 0.2468, adaptiveAccepted: true },
      forecastBest: { tpPct: 14, slPct: 6, forecastR: 1.23, meanR: 0.2 } };
    const partial: OptimizationStudy = { ...structuredClone(resistanceManualStudy), status: "cancelled",
      result: { ...resistanceManualStudy.result, reason: "cancelled", best: { ...resistanceManualStudy.result.best, partial: true } } };
    const empty: OptimizationStudy = { ...structuredClone(resistanceContinuousStudy), id: 63, recommendedPair: null,
      result: { ...resistanceContinuousStudy.result, best: null, progress: { ...resistanceContinuousStudy.result.progress, best_score: null, scorable_trials: 0 } } };
    const state = await fixture(page, baseURL!, [native, partial, empty]);
    await page.setViewportSize(viewport); await page.goto("/algorithms");
    const history = page.getByRole("region", { name: "История оптимизации · Resistance short", exact: true });
    const row = history.getByRole("row").filter({ has: page.getByRole("button", { name: "Результат исследования 61", exact: true }) });
    await expect(row.getByRole("cell", { name: "0.28 R", exact: true })).toBeVisible();
    await expect(row.getByRole("cell", { name: "TP 14% / SL 6%", exact: true })).toBeAttached();
    await expect(row.getByRole("button", { name: "График PNG исследования 61 недоступен", exact: true })).toBeDisabled();
    await history.getByRole("button", { name: "Результат исследования 61", exact: true }).click();
    let dialog = page.getByRole("dialog");
    await expect(dialog.getByRole("heading", { name: "Лучший score: 0.28 R", exact: true })).toBeVisible();
    const selected = dialog.getByRole("region", { name: "Рекомендованная пара", exact: true });
    await expect(selected).toBeVisible();
    await expect(selected).toContainText("4% / 2%");
    await expect(selected).toContainText("-0.75 R");
    await expect(selected).toContainText("0.91 R");
    await expect(selected).toContainText("0.25 R");
    await expect(selected).not.toContainText("14% / 6%");
    await expect(selected).toContainText("Это не статус текущего профиля.");
    expect(await dialog.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
    await page.screenshot({ path: testInfo.outputPath(`native-selected-${viewport.width}.png`) });
    await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
    await expect(history.getByRole("button", { name: "Результат исследования 61", exact: true })).toBeFocused();
    await history.getByRole("button", { name: "Результат исследования 62", exact: true }).click();
    dialog = page.getByRole("dialog");
    await expect(dialog.getByRole("heading", { name: "Лучший score: 0.50 R", exact: true })).toBeVisible();
    await dialog.getByRole("button", { name: "О лучшем score", exact: true }).click();
    await expect(page.getByRole("tooltip")).toContainText("Частичный итог остановленного исследования.");
    await page.keyboard.press("Escape");
    await expect(dialog.getByText('{"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"}', { exact: true })).toBeAttached();
    await expect(dialog).not.toContainText("[object Object]");
    await expect(dialog.getByRole("region", { name: "Рекомендованная пара", exact: true })).toContainText("Сохранённая рекомендованная пара недоступна.");
    expect(await dialog.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
    await page.screenshot({ path: testInfo.outputPath(`manual-partial-${viewport.width}.png`) });
    await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
    await history.getByRole("button", { name: "Результат исследования 63", exact: true }).click();
    dialog = page.getByRole("dialog");
    await expect(dialog.getByText("Нет оценимого native-кандидата. Отсутствующий score не равен нулю.", { exact: true })).toBeVisible();
    await expect(dialog.getByRole("region", { name: "Рекомендованная пара", exact: true })).toHaveCount(0);
    await expect(dialog.getByRole("heading", { name: /Лучший score:/ })).toHaveCount(0);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    expect(state.calls.every((call) => call.method === "GET")).toBe(true);
    expect(state.blocked).toEqual([]); expect(state.errors).toEqual([]);
    await page.screenshot({ path: testInfo.outputPath(`native-unavailable-${viewport.width}.png`) });
    await testInfo.attach("native-saved-mock-evidence", { contentType: "application/json", body: JSON.stringify({ viewport, objectiveScore: resistanceContinuousStudy.result.best.objective_score,
      originalSelectedPair: native.recommendedPair, forecastBest: native.forecastBest, blocked: state.blocked, errors: state.errors, calls: state.calls }, null, 2) });
  });
}
