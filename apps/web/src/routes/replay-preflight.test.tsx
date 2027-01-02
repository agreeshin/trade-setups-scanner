import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { afterEach, expect, it, vi } from "vitest";
import { RunsPage } from "./runs-page";
import { replayRange } from "./platform-controls";
import { ReplayPreflight, type PreflightResponse } from "./replay-preflight";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });
const identity = { exchange: "bybit", category: "linear", symbol: "BTCUSDT" };
const preview: PreflightResponse = {
  checkedAt: "2026-11-01T00:00:00Z", algorithmVersion: "fixed-v2", requiredHistoryMinutes: 43200, canRun: true,
  request: { instruments: [identity], fromUnix: 100, toUnix: 200, algorithmId: "price_volume_spike", algorithmVersion: "fixed-v2", params: { priceGrowthPct: "19", baselineLongDays: 30 }, async: true },
  results: [{ ...identity, cacheHit: true, status: "cached", computedAt: "2026-10-01T00:00:00Z", quality: null, setupCount: 0 }],
};
const nativePreview: PreflightResponse = {
  ...preview,
  algorithmVersion: resistanceAlgorithm.version,
  requiredHistoryMinutes: null,
  requiredHistory: "canonical_saved_prefix",
  request: { ...preview.request, algorithmId: resistanceAlgorithm.id, algorithmVersion: resistanceAlgorithm.version, params: resistanceAlgorithm.params },
  results: [{
    ...identity, cacheHit: false, status: "ready", error: null,
    coverage: {
      instrumentId: 1, fromUnix: 0, toUnix: 6000, splitUnix: 3000, canonicalStart: 0,
      expectedMinutes: 100, presentMinutes: 100, missingMinutes: 0,
      warmupExpectedMinutes: 50, warmupPresentMinutes: 50,
      signalExpectedMinutes: 50, signalPresentMinutes: 50,
      gaps: [], gapCount: 0, offset: 0, limit: 50, checkedAt: "2026-11-01T00:00:00Z",
    },
  }],
};
function mockApi(options: { offline?: boolean; legacy?: boolean; native?: boolean; check?: (signal: AbortSignal | null | undefined) => Promise<Response>; launchStatus?: number } = {}) {
  const writes: { path: string; body: unknown }[] = [];
  const fetcher = vi.fn((path: string, init?: RequestInit) => {
    if (init?.method === "POST") writes.push({ path, body: JSON.parse(typeof init.body === "string" ? init.body : "{}") as unknown });
    if (path === "/v1/replay-preflight") return options.check ? options.check(init?.signal) : Promise.resolve(new Response(JSON.stringify(options.native ? nativePreview : preview)));
    if (path === "/v1/replay-runs" && init?.method === "POST") return Promise.resolve(new Response("{}", { status: options.launchStatus ?? 200 }));
    if (path === "/v1/algorithms?scope=manual") return Promise.resolve(Response.json({ algorithms: [
      { id: "price_volume_spike", name: "Алгоритм", version: "current-v1" },
      { id: "price_drop_volume_spike", name: "Падение цены", version: "1" },
      resistanceAlgorithm,
      ...["bullish", "bearish"].map(side => ({ id: `triangles_${side}`, name: side === "bullish" ? "Бычьи треугольники" : "Медвежьи треугольники", version: "1", manualOnly: true, enabled: false,
        geometryDraft: { version: "2", params: { minQuality: 0, useWicks: true }, fields: [{ key: "minQuality", type: "integer", label: "Качество", min: 0, max: 100 }] } })),
    ] }));
    if (path === "/v1/instruments") return Promise.resolve(new Response(JSON.stringify({ instruments: [{ ...identity, id: 1, status: "active" }] }), { status: options.offline ? 503 : 200 }));
    if (path === "/v1/settings/ui") return Promise.resolve(new Response(JSON.stringify({ value: { replay: { symbols: "BTCUSDT", algorithmId: "price_volume_spike", from: "2026-11-01T12:00", to: "2026-11-01T13:00", ...(options.legacy ? {} : { instruments: [identity] }) } } })));
    return Promise.resolve(new Response(JSON.stringify({ runs: [] })));
  });
  vi.stubGlobal("fetch", fetcher);
  return { writes, fetcher };
}
async function openForm() {
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  await waitFor(() => expect(screen.getByRole("button", { name: "Проверить данные" })).toBeEnabled());
}
it.each(["bullish", "bearish"])("confirms only the exact allowed triangles_%s replay snapshot", async (side) => {
  const algorithmId = `triangles_${side}`;
  const range = replayRange("2026-11-01T12:00", "2026-11-01T13:00");
  // The page sends the remembered v1 settings explicitly (no editable fields in this catalog fixture).
  const input = { algorithmId, algorithmVersion: "1", params: {}, instruments: [identity], ...range };
  const params = { timeframes: ["1m", "5m"], signalMode: "recognition", [`${side}Ascending`]: false };
  const request = { ...input, algorithmVersion: "1", params, async: true };
  const canonicalStart = range.fromUnix - 3600;
  let canRun = false;
  const { writes } = mockApi({ check: () => Promise.resolve(Response.json({
    checkedAt: preview.checkedAt, algorithmId, algorithmVersion: "1", params, ...range, request, canRun,
    requiredHistoryMinutes: null, requiredHistory: "canonical_saved_prefix",
    results: [{ ...identity, cacheHit: false, error: null, ...(canRun ? {
      status: "ready", warmupMinutes: 60, workMinutes: 120,
      coverage: { ...nativePreview.results[0]!.coverage, canonicalStart, fromUnix: canonicalStart,
        splitUnix: range.fromUnix, toUnix: range.toUnix, expectedMinutes: 120, presentMinutes: 120,
        warmupExpectedMinutes: 60, warmupPresentMinutes: 60, signalExpectedMinutes: 60, signalPresentMinutes: 60 },
    } : { status: "no_usable_data", coverage: null }) }],
  })) });
  await openForm();
  const select = screen.getByRole<HTMLSelectElement>("combobox", { name: "Алгоритм" });
  expect(Array.from(select.options, option => option.value).filter(Boolean).sort()).toEqual([
    "price_drop_volume_spike", "price_volume_spike", "resistance_short", "triangles_bearish", "triangles_bullish",
  ]);
  await userEvent.selectOptions(select, algorithmId);
  const check = screen.getByRole("button", { name: "Проверить данные" });
  await userEvent.click(check);
  const launch = await screen.findByRole("button", { name: "Запустить проверенный расчёт" });
  expect(launch).toBeDisabled();
  await userEvent.click(launch);
  const preflight = { path: "/v1/replay-preflight", body: input };
  expect(writes).toEqual([preflight]);
  canRun = true;
  await userEvent.click(check);
  await userEvent.click(await screen.findByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(await screen.findByText(/Начало канонического префикса/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  await userEvent.click(screen.getByRole("button", { name: "Запустить проверенный расчёт" }));
  await screen.findByText(/Запрос запуска принят/);
  expect(writes).toEqual([preflight, preflight, { path: "/v1/replay-runs", body: request }]);
});
it.each(["triangles_bullish", "triangles_bearish"])("launches %s v2 only from its current preview", async algorithmId => {
  const input = { algorithmId, algorithmVersion: "2", instruments: [identity], params: { minQuality: 67, useWicks: true },
    ...replayRange("2026-11-01T12:00", "2026-11-01T13:00") };
  const request = { ...input, async: true };
  const { writes } = mockApi({ check: () => Promise.resolve(Response.json({ ...preview, algorithmVersion: "2", request })) });
  await openForm();
  await userEvent.selectOptions(screen.getByLabelText("Алгоритм"), algorithmId);
  const edit = async (version: "1" | "2", quality?: string) => {
    await userEvent.click(screen.getByRole("button", { name: "Настроить алгоритм" }));
    const dialog = within(await screen.findByRole("dialog", { name: `Настройки запуска · ${algorithmId === "triangles_bullish" ? "Бычьи треугольники" : "Медвежьи треугольники"}` }));
    // Both v2 edits start from the remembered v1 state; the modal never remembers the picker.
    if (quality !== undefined) expect(dialog.getByLabelText("Версия алгоритма")).toHaveValue("1");
    await userEvent.selectOptions(dialog.getByLabelText("Версия алгоритма"), version);
    if (quality !== undefined) fireEvent.change(dialog.getByLabelText("Качество"), { target: { value: quality } });
    await userEvent.click(dialog.getByRole("button", { name: "Закрыть без сохранения" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  };
  await edit("2", "67");
  const check = screen.getByRole("button", { name: "Проверить данные" });
  await userEvent.click(check);
  await screen.findByText("Запустить проверенный расчёт");
  // Editing the run settings invalidates a preview computed for other values.
  await edit("1");
  expect(screen.queryByText("Запустить проверенный расчёт")).toBeNull();
  await edit("2", "67");
  await userEvent.click(check);
  await userEvent.click(await screen.findByText("Запустить проверенный расчёт"));
  const preflight = { path: "/v1/replay-preflight", body: input };
  expect(writes).toEqual([preflight, preflight, { path: "/v1/replay-runs", body: request }]);
});

it("confirms a partial triangle replay without dropping instruments", async () => {
  const instruments = Array.from({ length: 848 }, (_, i) => ({ ...identity, symbol: `S${i}` }));
  const request = { ...preview.request, algorithmId: "triangles_bullish", instruments };
  const results = instruments.map((item, i) => ({ ...item, cacheHit: false, status: i < 102 ? "no_usable_data" : "ready", coverage: i < 102 ? null : nativePreview.results[0]!.coverage }));
  const { writes } = mockApi({ check: () => Promise.resolve(Response.json({ ...preview, request, results })) });
  await openForm();
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  expect(await screen.findByText(/Нет пригодных данных: 102 из 848/)).toHaveTextContent("746");
  expect(writes).toHaveLength(1);
  await userEvent.click(screen.getByRole("button", { name: "Запустить частичный расчёт" }));
  expect(writes[1]).toEqual({ path: "/v1/replay-runs", body: request });
});
it("renders nested resistance preflight parameters without flattening native false or timeframe sets", async () => {
  const request: PreflightResponse["request"] = { ...preview.request, algorithmId: resistanceAlgorithm.id, params: { ...resistanceAlgorithm.params, requireDivergence: false } };
  render(<ReplayPreflight preview={{ ...preview, request }} />);
  await userEvent.click(screen.getByText("Снимок параметров для подтверждения"));
  expect(screen.getByText(JSON.stringify(resistanceAlgorithm.params.imbalance))).toBeVisible();
  expect(screen.getByText("false")).toBeVisible();
  expect(request.params.divergenceTimeframes).toEqual(["1h"]);
});
it("labels readiness with the checked request version and exposes a server version mismatch", () => {
  render(<ReplayPreflight preview={{ ...preview, algorithmVersion: "2", request: { ...preview.request, algorithmVersion: "1" }, requiredHistory: "bounded_saved_frames" }} />);
  expect(screen.getByText(/Проверенная версия алгоритма: 1/)).toHaveTextContent("bounded-прогрев");
  expect(screen.getByRole("alert")).toHaveTextContent("готовность версии 2");
  expect(screen.getByRole("alert")).toHaveTextContent("запрос содержит версию 1");
});
it("checks cache offline using persisted identities and launches only the exact confirmed snapshot", async () => {
  const { writes } = mockApi({ offline: true });
  await openForm();
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await userEvent.click(await screen.findByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(await screen.findByText(/Качество: Качество не сохранено/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(writes.map((item) => item.path)).toEqual(["/v1/replay-preflight"]);
  expect(writes[0]?.body).toMatchObject({ instruments: [identity] });
  expect(screen.queryByText(/Прогрев:/)).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Запустить проверенный расчёт" }));
  await screen.findByText(/Запрос запуска принят/);
  expect(writes[1]).toEqual({ path: "/v1/replay-runs", body: preview.request });
});
it("does not invent an offline identity from a legacy symbol-only preference", async () => {
  const { writes } = mockApi({ offline: true, legacy: true });
  await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await screen.findByText(/По одним символам offline-проверка невозможна/);
  expect(writes).toHaveLength(0);
});
it("saves lowercase symbols with full identities and reopens them for offline cache preflight", async () => {
  const { writes } = mockApi();
  const original = globalThis.fetch;
  let offline = false;
  let saved: Record<string, unknown> = { symbols: " btcusdt, btcusdt ", algorithmId: "price_volume_spike", from: "2026-11-01T12:00", to: "2026-11-01T13:00" };
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    if (path === "/v1/settings/ui") {
      if (init?.method === "PUT" && typeof init.body === "string") saved = (JSON.parse(init.body) as { value: { replay: Record<string, unknown> } }).value.replay;
      return Promise.resolve(new Response(JSON.stringify({ value: { replay: saved } })));
    }
    if (offline && path === "/v1/instruments") return Promise.resolve(new Response("{}", { status: 503 }));
    return original(path, init);
  }));
  const first = render(<MemoryRouter><RunsPage /></MemoryRouter>);
  await waitFor(() => expect(screen.getByRole("button", { name: "Сохранить форму" })).toBeEnabled());
  await userEvent.click(screen.getByRole("button", { name: "Сохранить форму" }));
  await screen.findByText("Форма и настройки запуска сохранены в базе сигналов.");
  expect(saved).toMatchObject({ symbols: "BTCUSDT", instruments: [identity] });
  first.unmount(); offline = true;
  await openForm();
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await userEvent.click(await screen.findByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(await screen.findByText(/Качество: Качество не сохранено/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(writes.find((item) => item.path === "/v1/replay-preflight")?.body).toMatchObject({ instruments: [identity] });
  expect(writes.some((item) => item.path === "/v1/replay-runs")).toBe(false);
});
it("aborts preflight on edits and ignores an aborted late response", async () => {
  let resolveLate: ((response: Response) => void) | undefined;
  let signal: AbortSignal | null | undefined;
  const { writes } = mockApi({ check: (value) => { signal = value; return new Promise((resolve) => { resolveLate = resolve; }); } });
  await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await waitFor(() => expect(resolveLate).toBeDefined());
  fireEvent.change(screen.getByLabelText("Конец"), { target: { value: "2026-11-01T14:00" } });
  expect(signal?.aborted).toBe(true);
  await act(async () => { resolveLate?.(new Response(JSON.stringify(preview))); await Promise.resolve(); });
  expect(screen.queryByRole("button", { name: "Запустить проверенный расчёт" })).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Показать проверенные наборы свечей" })).not.toBeInTheDocument();
  expect(writes).toHaveLength(1);
});
it("invalidates a ready preview on selection change", async () => {
  mockApi(); await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await screen.findByRole("button", { name: "Запустить проверенный расчёт" });
  await userEvent.click(screen.getByRole("button", { name: "Выбрать инструменты" }));
  await userEvent.click(screen.getByRole("button", { name: "Убрать все" }));
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(screen.queryByRole("button", { name: "Запустить проверенный расчёт" })).not.toBeInTheDocument();
});
it("aborts an in-flight preflight on unmount", async () => {
  let signal: AbortSignal | null | undefined;
  mockApi({ check: (value) => { signal = value; return new Promise(() => undefined); } });
  const view = render(<MemoryRouter><RunsPage /></MemoryRouter>);
  await waitFor(() => expect(screen.getByRole("button", { name: "Проверить данные" })).toBeEnabled());
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await waitFor(() => expect(signal).toBeDefined()); view.unmount();
  expect(signal?.aborted).toBe(true);
});
it("shows an HTTP preflight failure without restoring confirmation", async () => {
  const { writes } = mockApi({ check: () => Promise.resolve(new Response("{}", { status: 502 })) });
  await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Проверка данных недоступна: HTTP 502");
  expect(screen.queryByRole("button", { name: "Запустить проверенный расчёт" })).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Показать проверенные наборы свечей" })).not.toBeInTheDocument();
  expect(writes).toHaveLength(1);
});
it("renders the native canonical prefix and launches the exact frozen native request", async () => {
  const { writes } = mockApi({ native: true });
  await openForm();
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  expect(await screen.findByText(/Требуемая история: канонический сохранённый префикс/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(await screen.findByText(/Начало канонического префикса:/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  await userEvent.click(screen.getByRole("button", { name: "Запустить проверенный расчёт" }));
  await screen.findByText(/Запрос запуска принят/);
  expect(writes[1]).toEqual({ path: "/v1/replay-runs", body: nativePreview.request });
});
it("explains native no usable data without reporting a source outage", async () => {
  mockApi({ check: () => Promise.resolve(new Response(JSON.stringify({
    ...nativePreview, canRun: false,
    results: [{ ...identity, cacheHit: false, status: "no_usable_data", coverage: null, error: null }],
  }))) });
  await openForm();
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await userEvent.click(await screen.findByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(await screen.findByText("Нет пригодных данных для расчёта. Это не означает пустую историю.")).toBeVisible();
  expect(screen.queryByText(/Покрытие недоступно/)).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(screen.getByRole("button", { name: "Запустить проверенный расчёт" })).toBeDisabled();
});
it("keeps honest preview when launch fails and blocks canRun false", async () => {
  mockApi({ launchStatus: 409 }); await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  await userEvent.click(await screen.findByRole("button", { name: "Запустить проверенный расчёт" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("HTTP 409");
  expect(screen.getByRole("heading", { name: "Предварительная проверка данных" })).toBeVisible();
});
it.each(["unavailable", "not_found"] as const)("blocks confirmation for %s without creating jobs", async (status) => {
  const { writes } = mockApi({ check: () => Promise.resolve(new Response(JSON.stringify({ ...preview, canRun: false, results: [{ ...identity, cacheHit: false, status, error: "upstream unavailable" }] }))) });
  await openForm(); await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  expect(await screen.findByRole("button", { name: "Запустить проверенный расчёт" })).toBeDisabled();
  expect(screen.queryByText(/в этом входном диапазоне истории нет/)).not.toBeInTheDocument();
  expect(writes).toHaveLength(1);
});
it("reports known empty history in the dialog and bounds the gap preview", async () => {
  render(<ReplayPreflight preview={{ ...preview, results: [{ ...identity, cacheHit: false, status: "ready", coverage: { instrumentId: 1, fromUnix: 0, toUnix: 6000, splitUnix: 3000, expectedMinutes: 100, presentMinutes: 0, missingMinutes: 100, warmupExpectedMinutes: 50, warmupPresentMinutes: 0, signalExpectedMinutes: 50, signalPresentMinutes: 0, gaps: Array.from({ length: 51 }, (_, index) => ({ fromUnix: index * 60, toUnix: (index + 1) * 60 })), gapCount: 200, offset: 0, limit: 50, checkedAt: "2026-11-01T00:00:00Z" } }] }} />);
  expect(screen.queryByText(/в этом входном диапазоне истории нет/)).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Показать проверенные наборы свечей" }));
  expect(screen.getByText(/Проверено: в этом входном диапазоне истории нет/)).toBeVisible();
  expect(screen.getByText("Пропуски: показано 50 из 200 интервалов")).toBeVisible();
  expect(screen.getAllByRole("listitem")).toHaveLength(50);
  expect(screen.queryByText(/Запуск недоступен:/)).not.toBeInTheDocument();
});
