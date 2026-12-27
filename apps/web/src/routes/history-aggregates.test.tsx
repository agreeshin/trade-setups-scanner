import { afterEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { CollectionLiveOverview, HistoryAggregates } from "./history-aggregates";
import { applyInterfaceSettings, DEFAULT_INTERFACE_SETTINGS } from "../lib/datetime-format";
import { AGGREGATE_TIMEFRAMES, type AggregateLiveOverview, type LiveReadiness, type SavedAggregate } from "../lib/aggregate-api";

const instruments = [
  { id: 3, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active" },
  { id: 4, exchange: "bybit", category: "linear", symbol: "OLDUSDT", status: "delisted" },
];
const job = { id: "514b7de4-6748-4119-9a4d-812c13d299ea", instrumentId: 3, kind: "history", timeframes: ["2m"], fromUnix: 1767225600, toUnix: 1767312000,
  effectiveFromUnix: 1767225600, effectiveToUnix: 1767312000, cursorUnix: 1767225600, status: "queued", error: null, createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z" };
const head: SavedAggregate = { instrumentId: 3, timeframe: "1h", openTimeUnix: 1767225600, endTimeUnix: 1767229200,
  candle: { open: "1.000000000000000001", high: "2", low: "1", close: "2", volume: "3", quoteTurnover: "4" },
  timeClosed: false, realComplete: false, realMinutes: 1, expectedMinutes: 60, dataThroughUnix: null, maxMinuteUnix: 1767225720,
  quality: { incompleteReasons: ["missing_first_minute"], missingMinutes: 59, noTradeMinutes: 0 }, provenance: { source: "canonical_closed_1m", version: 1, normalizationVersion: 2, sourceEpoch: "source-epoch", sourceGeneration: "7" },
  computedAt: "2026-01-01T00:03:00Z", materializationAgeSeconds: 1000, sourceLagSeconds: null, revision: "1", current: true, liveEnabled: false, stale: true };
afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals(); vi.restoreAllMocks(); applyInterfaceSettings(DEFAULT_INTERFACE_SETTINGS); });

const isRead = (url: string) => /\/(candles|coverage)\?/.test(url);
function fixture(options: { readError?: number; jobsError?: boolean; statusError?: boolean; emptyCoverage?: "no_trade" | "missing"; savedHead?: SavedAggregate; paginate?: boolean } = {}) {
  const mutations: string[] = [];
  const fetch = vi.fn(async (url: string, init?: RequestInit) => {
    await Promise.resolve();
    const path = url.replace(/^https?:\/\/[^/]+/, "");
    const parsed = new URL(path, "http://fixture");
    if (init?.method && init.method !== "GET") {
      mutations.push(`${init.method} ${path}`);
      throw new Error("Read-only inspector must not mutate");
    }
    if (parsed.pathname.endsWith("/jobs")) return new Response(JSON.stringify({ jobs: [job] }), { status: options.jobsError ? 503 : 200 });
    if (parsed.pathname.endsWith("/status")) return new Response(JSON.stringify({ pendingJobs: 1, dirtyInstruments: 1, dirtyBytes: 100, oldestDirtyAt: "2026-01-01T00:00:00Z" }), { status: options.statusError ? 503 : 200 });
    if (isRead(path)) return new Response(JSON.stringify({
      candles: options.emptyCoverage && parsed.pathname.endsWith("/coverage") && parsed.searchParams.get("includePartial") === "true"
        ? [{ ...head, candle: null, current: false, timeClosed: true, realMinutes: 0, maxMinuteUnix: null, quality: { incompleteReasons: ["no_real_minutes"], missingMinutes: options.emptyCoverage === "missing" ? 60 : 0, noTradeMinutes: options.emptyCoverage === "no_trade" ? 60 : 0 } }] : [],
      heads: parsed.searchParams.get("includeCurrent") === "true" ? [options.savedHead ?? head] : [], snapshot: { epoch: "epoch", revision: "4" },
      nextCursorUnix: options.paginate && !parsed.searchParams.has("afterUnix") ? 1767229200 : null, checkedAt: "2026-01-01T00:00:00Z",
    }), { status: options.readError ?? 200 });
    throw new Error(`Unexpected request: ${path}`);
  });
  vi.stubGlobal("fetch", fetch); return { fetch, mutations };
}
async function selectInstrument() { await userEvent.selectOptions(screen.getByLabelText("Инструмент старших свечей"), "3"); await screen.findByText(/Ожидают\/выполняются: 1/); }
function dates() {
  fireEvent.change(screen.getByLabelText("Начало просмотра"), { target: { value: "2026-01-01T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец просмотра"), { target: { value: "2026-01-02T00:00" } });
}
it("is an optional read-only inspector and directs history/live management to ordinary controls", async () => {
  const { fetch, mutations } = fixture(); render(<HistoryAggregates instruments={instruments} active />);
  expect(fetch).not.toHaveBeenCalled();
  expect(screen.getByText(/Все 11 периодов подготавливаются обычной массовой загрузкой истории/)).toBeInTheDocument();
  expect(screen.getByText(/Прежнюю историю подготовьте одним обычным запуском/)).toBeInTheDocument();
  expect(screen.getByText(/Загрузка истории не включает выключенный сбор/)).toBeInTheDocument();
  await selectInstrument();
  expect(screen.queryByRole("switch")).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: /Заполнить|Включить live|Выключить live|Отменить/ })).not.toBeInTheDocument();
  expect(screen.getAllByRole("option").filter((option) => option.parentElement === screen.getByLabelText("Период просмотра"))).toHaveLength(11);
  await userEvent.click(within(screen.getByRole("region", { name: "Задания старшей истории" })).getByRole("button", { name: "О разделе" }));
  expect(screen.getByText(/Последние 50 заданий.*не являются прогрессом всего плана/)).toBeInTheDocument();
  expect(mutations).toEqual([]);
});
it("only reads when changing instruments, refreshing saved state and remounting", async () => {
  const { fetch, mutations } = fixture(); const view = render(<HistoryAggregates instruments={instruments} active />); await selectInstrument();
  await userEvent.selectOptions(screen.getByLabelText("Инструмент старших свечей"), "4");
  await screen.findByText(/Ожидают\/выполняются: 1/);
  await userEvent.click(screen.getByRole("button", { name: "Обновить сохранённое состояние" }));
  expect(fetch.mock.calls.some(([url]) => url.includes("instrumentId=4"))).toBe(true);
  view.unmount();
  render(<HistoryAggregates instruments={instruments} active />); await selectInstrument();
  expect(fetch.mock.calls.every(([, init]) => !init?.method || init.method === "GET")).toBe(true);
  expect(mutations).toEqual([]);
});
it("requires explicit reads and head opt-in, and separates time closure, real completeness, prefix and staleness", async () => {
  const { fetch, mutations } = fixture(); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  expect(fetch.mock.calls.some(([url]) => isRead(url))).toBe(false);
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  await screen.findByText(/Подходящих сохранённых исторических свечей нет/);
  let reads = fetch.mock.calls.filter(([url]) => isRead(url));
  expect(reads[0]![0]).toContain("/coverage?");
  expect(reads[0]![0]).toContain("includePartial=false"); expect(reads[0]![0]).toContain("includeCurrent=false");
  await userEvent.click(screen.getByLabelText("Показывать текущую свечу (head)"));
  expect(fetch.mock.calls.filter(([url]) => isRead(url))).toHaveLength(reads.length);
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText("Head устарел: live выключен")).toBeInTheDocument();
  expect(screen.getByText("Период не завершён")).toBeInTheDocument(); expect(screen.getByText("Неполная")).toBeInTheDocument();
  expect(screen.getByText(/нет непрерывного префикса/)).toBeInTheDocument(); expect(screen.getByText("Задержка источника: неизвестна")).toBeInTheDocument();
  expect(screen.getByText(/O 1.000000000000000001/)).toBeInTheDocument(); expect(screen.getByText(/Не означает непрерывность/)).toBeInTheDocument();
  expect(screen.getByText(/epoch source-epoch · generation 7 · ревизия 1/)).toBeInTheDocument();
  expect(mutations).toEqual([]); reads = fetch.mock.calls.filter(([url]) => isRead(url)); expect(reads.at(-1)![0]).toContain("includeCurrent=true");
});
it.each(["no_trade", "missing"] as const)("shows saved empty %s coverage only after partial opt-in, without fabricated prices", async (reason) => {
  const { mutations } = fixture({ emptyCoverage: reason }); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  await screen.findByText(/Подходящих сохранённых исторических свечей нет/);
  expect(screen.queryByText("Реальных цен нет; свеча не создана.")).not.toBeInTheDocument();
  await userEvent.click(screen.getByLabelText("Показывать неполные свечи"));
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText("Реальных цен нет; свеча не создана.")).toBeInTheDocument();
  expect(screen.getByText("0 / 60 реальных минут")).toBeInTheDocument(); expect(screen.getByText("нет реальных минут")).toBeInTheDocument();
  expect(screen.getByText(reason === "no_trade" ? "Без торговли: 60; пропущено: 0." : "Без торговли: 0; пропущено: 60.")).toBeInTheDocument();
  expect(screen.queryByText(/O 1.000000000000000001/)).not.toBeInTheDocument(); expect(mutations).toEqual([]);
});
it("does not label an enabled stale head as disabled or complete and keeps mixed/lifecycle quality", async () => {
  fixture({ savedHead: { ...head, liveEnabled: true, quality: { noTradeMinutes: 2, missingMinutes: 57, lifecyclePartial: true, incompleteReasons: ["verified_no_trade", "missing_internal_minutes", "instrument_lifecycle"] } } });
  render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  await userEvent.click(screen.getByLabelText("Показывать текущую свечу (head)"));
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText("Live включён: head устарел")).toBeInTheDocument();
  expect(screen.queryByText(/live выключен/)).not.toBeInTheDocument();
  expect(screen.queryByText("Полная реальными минутами")).not.toBeInTheDocument();
  expect(screen.getByText("Без торговли: 2; пропущено: 57.")).toBeInTheDocument();
  expect(screen.getByText("неполный период листинга")).toBeInTheDocument();
  expect(screen.getByText("есть маркеры без торговли")).toBeInTheDocument();
});
it("retains the original range, flags and snapshot when paging saved coverage", async () => {
  const { fetch, mutations } = fixture({ paginate: true }); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  await userEvent.click(screen.getByLabelText("Показывать неполные свечи"));
  await userEvent.click(screen.getByLabelText("Показывать текущую свечу (head)"));
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  await userEvent.click(await screen.findByRole("button", { name: "Следующие 50 свечей" }));
  await screen.findByText(/Снимок epoch \/ 4/);
  const reads = fetch.mock.calls.filter(([url]) => isRead(url));
  const first = new URL(reads[0]![0], "http://fixture").searchParams;
  const next = new URL(reads.at(-1)![0], "http://fixture").searchParams;
  for (const key of ["instrumentId", "timeframe", "fromUnix", "toUnix", "limit", "includePartial", "includeCurrent"]) expect(next.get(key)).toBe(first.get(key));
  expect(next.get("afterUnix")).toBe("1767229200");
  expect(next.get("snapshotEpoch")).toBe("epoch"); expect(next.get("snapshotRevision")).toBe("4");
  expect(screen.queryByRole("button", { name: "Следующие 50 свечей" })).not.toBeInTheDocument();
  expect(mutations).toEqual([]);
});
it.each([409, 503])("reports read HTTP%s and job/status failures as unknown, not complete empty coverage", async (status) => {
  const { mutations } = fixture({ readError: status, jobsError: true, statusError: true }); render(<HistoryAggregates instruments={instruments} active />);
  await userEvent.selectOptions(screen.getByLabelText("Инструмент старших свечей"), "3"); dates();
  expect(await screen.findByText(/Задания неизвестны/)).toBeInTheDocument();
  expect(await screen.findByText(/Отставание агрегатора неизвестно/)).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText(/Качество и свежесть неизвестны/)).toBeInTheDocument();
  expect(screen.queryByText(/Подходящих сохранённых исторических свечей нет/)).not.toBeInTheDocument();
  expect(mutations).toEqual([]);
});
it("validates the read range locally without creating a history job", async () => {
  const { fetch, mutations } = fixture(); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  fireEvent.change(screen.getByLabelText("Начало просмотра"), { target: { value: "2026-01-03T00:00" } });
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(screen.getByRole("alert")).toBeInTheDocument();
  expect(fetch.mock.calls.some(([url]) => isRead(url))).toBe(false); expect(mutations).toEqual([]);
});
it("polls only GETs while active and releases its timers/inflight requests on inactive tabs", async () => {
  const { fetch, mutations } = fixture(); const view = render(<HistoryAggregates instruments={instruments} active />); await selectInstrument();
  view.rerender(<HistoryAggregates instruments={instruments} active={false} />);
  vi.useFakeTimers();
  view.rerender(<HistoryAggregates instruments={instruments} active />);
  await act(async () => { await Promise.resolve(); });
  const before = fetch.mock.calls.length;
  await act(async () => { await vi.advanceTimersByTimeAsync(3001); });
  expect(fetch.mock.calls.length).toBeGreaterThan(before); expect(mutations).toEqual([]);
  view.rerender(<HistoryAggregates instruments={instruments} active={false} />); const paused = fetch.mock.calls.length;
  await act(async () => { await vi.advanceTimersByTimeAsync(9000); }); expect(fetch.mock.calls).toHaveLength(paused);
  expect(fetch.mock.calls.some(([, init]) => init?.signal?.aborted)).toBe(true);
  view.unmount(); expect(vi.getTimerCount()).toBe(0);
  expect(fetch.mock.calls.every(([, init]) => !init?.method || init.method === "GET")).toBe(true);
});

type LiveItem = AggregateLiveOverview["items"][number];
function liveItem(id: number, readiness: LiveReadiness = "pending", overrides: Partial<LiveItem> = {}): LiveItem {
  return { instrumentId: id, symbol: `LIVE${id}`, rawEnabled: readiness !== "disabled", rawLatestOpenTimeUnix: 1767225720,
    expectedRawOpenTimeUnix: 1767225720, rawWaiting: readiness === "waiting_raw",
    job: { id: `live-job-${id}`, status: readiness === "failed" ? "failed" : "running", phase: "fresh", cursorUnix: 1767225780,
      goalUnix: 1767225780, admitted: readiness !== "throttled", error: readiness === "throttled" ? "waiting_database_bytes" : readiness === "failed" ? "saved_live_failure" : null, updatedAt: "2026-01-01T00:03:00Z" },
    timeframes: AGGREGATE_TIMEFRAMES.map((timeframe) => ({ timeframe, enabled: readiness !== "disabled", state: readiness, floorUnix: 1767225600,
      head: { openTimeUnix: 1767225600, endTimeUnix: 1767229200, realMinutes: 1, expectedMinutes: 60, dataThroughUnix: null,
        maxMinuteUnix: 1767225720, sourceThroughUnix: 1767225780, computedAt: "2026-01-01T00:03:00Z", stale: readiness !== "fresh" } })),
    ...overrides };
}
function livePage(items: LiveItem[], nextAfterInstrumentId: number | null = null): AggregateLiveOverview {
  return { version: 1, control: "collection_targets", checkedAt: "2026-01-01T00:03:00Z", timeframes: [...AGGREGATE_TIMEFRAMES], items, nextAfterInstrumentId };
}
function liveFixture(options: { status?: number; payload?: unknown; pages?: Record<string, AggregateLiveOverview> } = {}) {
  const mutations: string[] = [];
  const fetch = vi.fn(async (url: string, init?: RequestInit) => {
    if (init?.method && init.method !== "GET") { mutations.push(init.method); throw new Error("No live overview writes"); }
    const parsed = new URL(url, "http://fixture");
    expect(parsed.pathname).toBe("/v1/history/aggregates/live"); expect(parsed.searchParams.get("limit")).toBe("100");
    const cursor = parsed.searchParams.get("afterInstrumentId") ?? "0";
    await Promise.resolve();
    return new Response(JSON.stringify(options.pages?.[cursor] ?? options.payload ?? livePage([liveItem(1)])), { status: options.status ?? 200 });
  });
  vi.stubGlobal("fetch", fetch); return { fetch, mutations };
}

it("separates shared throttling from a job waiting for memory while older pages finish", async () => {
  const item = liveItem(1, "throttled");
  item.job!.error = "waiting_history_memory";
  const { mutations } = liveFixture({ payload: { ...livePage([item]), catchupCapacity: {
    configured: 4, cpuCeiling: 3, limit: 1, busy: 2, lastClaimMs: 325, limitedBy: "database",
  } } });
  render(<CollectionLiveOverview active revision={0} />);
  const summary = await screen.findByRole("region", { name: "Фоновая догрузка" });
  expect(summary).toHaveTextContent("Занято обработчиков: 2. Лимит для новых порций: 1.");
  expect(summary).toHaveTextContent("нагрузка на PostgreSQL");
  expect(summary).toHaveTextContent("325 мс без ожидания в очереди");
  expect(screen.getByText(/не хватает свободной памяти/)).toBeInTheDocument();
  expect(mutations).toEqual([]);
});

it("starts live overview as unknown and rejects an unsupported producer, without issuing commands", async () => {
  let settle!: (response: Response) => void;
  const fetch = vi.fn(() => new Promise<Response>((resolve) => { settle = resolve; })); vi.stubGlobal("fetch", fetch);
  render(<CollectionLiveOverview active revision={0} />);
  expect(screen.getByText(/Актуальность HTF неизвестна: чтение/)).toBeInTheDocument();
  expect(screen.queryByText(/все 11 периодов актуальны:/)).not.toBeInTheDocument();
  await act(async () => { settle(new Response(JSON.stringify({ version: 2, items: [] }))); await Promise.resolve(); });
  expect(screen.getByRole("alert")).toHaveTextContent(/Неподдерживаемый формат/);
  expect(screen.queryByText(/нет сохранённых целей/)).not.toBeInTheDocument();
  expect(fetch).toHaveBeenCalledTimes(1);
});

it.each([404, 503])("keeps HTTP%s live overview failure unknown rather than fresh or empty success", async (status) => {
  const { mutations } = liveFixture({ status }); render(<CollectionLiveOverview active revision={0} />);
  expect(await screen.findByRole("alert")).toHaveTextContent(`HTTP ${status}`);
  expect(screen.queryByText(/все 11 периодов актуальны:/)).not.toBeInTheDocument();
  expect(screen.queryByText(/нет сохранённых целей/)).not.toBeInTheDocument(); expect(mutations).toEqual([]);
});

it("separates raw waiting, per-TF work states and partial freshness, retaining off heads and cursors read-only", async () => {
  const states: LiveReadiness[] = ["waiting_raw", "throttled", "warming", "catching_up", "fresh", "failed", "disabled", "pending"];
  const items = states.map((state, index) => liveItem(index + 1, state, state === "warming" ? { job: { ...liveItem(index + 1).job!, phase: "bootstrap" } }
    : state === "pending" ? { job: null, timeframes: liveItem(index + 1).timeframes.map((tf) => ({ ...tf, floorUnix: null, head: null })) } : {}));
  items[4]!.rawRegistrationLagMs = 420;
  items[4]!.timeframes[0]!.head!.registrationToHeadMs = 330;
  const { mutations } = liveFixture({ payload: livePage(items) }); render(<CollectionLiveOverview active revision={0} />);
  expect(await screen.findByText(/На этой странице инструментов: 8; все 11 периодов актуальны: 1/)).toBeInTheDocument();
  expect(screen.getByText(/Это не итог по всем целям/)).toBeInTheDocument();
  const row = (id: number) => within(screen.getByRole("row", { name: new RegExp(`^LIVE${id} `) }));
  expect(row(1).getByText("Raw ожидает закрытые минуты")).toBeInTheDocument();
  expect(row(1).getByText("Ожидание raw: 11")).toBeInTheDocument();
  expect(row(1).getByText("Актуальны 0 из 11 периодов")).toBeInTheDocument();
  expect(row(2).getByText("Ограничено ресурсами: 11")).toBeInTheDocument();
  expect(row(2).getByText("Ожидание доступного бюджета БД.")).toBeInTheDocument();
  expect(row(2).queryByRole("alert")).not.toBeInTheDocument();
  expect(row(3).getByText("Начальная сборка: 11")).toBeInTheDocument();
  expect(row(4).getByText("Догоняет: 11")).toBeInTheDocument();
  expect(row(5).getByText("Актуальны 11 из 11 периодов")).toBeInTheDocument();
  expect(row(6).getByText("Ошибка: 11")).toBeInTheDocument();
  expect(row(6).getByText("saved_live_failure")).toBeInTheDocument();
  expect(row(7).getByText("Raw-сбор выключен")).toBeInTheDocument();
  expect(row(8).getByText("Ожидает обработки: 11")).toBeInTheDocument();
  expect(row(8).getByText("Сохранённого live-задания нет")).toBeInTheDocument();
  await userEvent.click(row(7).getByRole("button", { name: "Периоды LIVE7" }));
  let detail = screen.getByRole("region", { name: "Периоды LIVE7" });
  expect(within(detail).getAllByText("Сохранённый head устарел")).toHaveLength(11);
  expect(within(detail).getAllByText("1 / 60 реальных минут")).toHaveLength(11);
  expect(within(detail).getAllByText(/нет непрерывного префикса/)).toHaveLength(11);
  expect(within(detail).getAllByText(/Источник обработан по:/)).toHaveLength(11);
  for (const tf of AGGREGATE_TIMEFRAMES) expect(within(detail).getByText(tf, { exact: true })).toBeInTheDocument();
  expect(row(7).getByText(/Checkpoint:/)).not.toHaveTextContent("неизвестно");
  await userEvent.click(row(5).getByRole("button", { name: "Периоды LIVE5" }));
  detail = screen.getByRole("region", { name: "Периоды LIVE5" });
  expect(row(5).getByText(/От закрытия до регистрации в БД: 420 мс/)).toBeVisible();
  expect(within(detail).getByText(/От регистрации минуты до расчёта: 330 мс/)).toBeVisible();
  expect(within(detail).getAllByText("Актуально", { exact: true })).toHaveLength(11);
  expect(within(detail).getAllByText("1 / 60 реальных минут")).toHaveLength(11);
  expect(within(detail).queryByText("Догоняет")).not.toBeInTheDocument();
  await userEvent.click(row(8).getByRole("button", { name: "Периоды LIVE8" }));
  detail = screen.getByRole("region", { name: "Периоды LIVE8" });
  expect(within(detail).getAllByText("Head не сохранён")).toHaveLength(11);
  expect(within(detail).getAllByText("Покрытие неизвестно")).toHaveLength(11);
  expect(screen.queryByRole("switch")).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: /Включить|Выключить|Заполнить|Отменить/ })).not.toBeInTheDocument();
  expect(mutations).toEqual([]);
});

it("labels normal background waits neutrally and background admission separately from actual freshness or failure", async () => {
  const waits = [
    ["waiting_raw", "Ожидание сохранённых закрытых минут raw."],
    ["waiting_live_capacity", "Ожидание свободной ёмкости фоновой live-обработки."],
    ["waiting_raw_reserve_or_fresh_backpressure", "Фоновая обработка уступает raw-сбору и свежим данным."],
  ] as const;
  const items = waits.map(([error], index) => liveItem(index + 1, index === 0 ? "waiting_raw" : "throttled", { job: { ...liveItem(index + 1).job!, status: "queued", error, admitted: false } }));
  items.push(liveItem(4, "fresh", { job: { ...liveItem(4).job!, admitted: false } }), liveItem(5, "failed"));
  liveFixture({ payload: livePage(items) }); render(<CollectionLiveOverview active revision={0} />);
  await screen.findByText(/На этой странице инструментов: 5; все 11 периодов актуальны: 1/);
  for (const [index, [, message]] of waits.entries()) {
    const row = within(screen.getByRole("row", { name: new RegExp(`^LIVE${index + 1} `) }));
    expect(row.getByText(message)).toHaveClass("text-muted-foreground");
    expect(row.queryByRole("alert")).not.toBeInTheDocument();
  }
  const fresh = within(screen.getByRole("row", { name: /^LIVE4 / }));
  expect(fresh.getByText(/Допуск фоновой работы: нет/)).toBeInTheDocument();
  expect(fresh.getByText("Актуальны 11 из 11 периодов")).toBeInTheDocument();
  expect(fresh.queryByRole("alert")).not.toBeInTheDocument();
  expect(within(screen.getByRole("row", { name: /^LIVE5 / })).getByRole("alert")).toHaveTextContent("saved_live_failure");
  expect(screen.queryByText(/Ресурсный допуск:/)).not.toBeInTheDocument();
});

it("replaces 100 live rows on pagination and resets to first page without retaining records", async () => {
  const { fetch, mutations } = liveFixture({ pages: {
    "0": livePage(Array.from({ length: 100 }, (_, i) => liveItem(i + 1)), 100),
    "100": livePage(Array.from({ length: 100 }, (_, i) => liveItem(i + 101))),
  } }); render(<CollectionLiveOverview active revision={0} />);
  await screen.findByText("LIVE1", { exact: true }); expect(screen.getAllByRole("row")).toHaveLength(101);
  await userEvent.click(screen.getByRole("button", { name: "Следующие 100 целей live" }));
  await screen.findByText("LIVE101", { exact: true }); expect(screen.queryByText("LIVE1", { exact: true })).not.toBeInTheDocument();
  expect(screen.getAllByRole("row")).toHaveLength(101);
  expect(fetch.mock.calls.at(-1)![0]).toBe("/v1/history/aggregates/live?limit=100&afterInstrumentId=100");
  await userEvent.click(screen.getByRole("button", { name: "С первой страницы live" }));
  await screen.findByText("LIVE1", { exact: true }); expect(screen.queryByText("LIVE101", { exact: true })).not.toBeInTheDocument();
  expect(mutations).toEqual([]);
});

it("ignores a late previous-page response and aborts its in-flight refresh on paging", async () => {
  let resolveOld!: (response: Response) => void;
  const fetch = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>();
  fetch.mockResolvedValueOnce(new Response(JSON.stringify(livePage([liveItem(1)], 1))));
  fetch.mockImplementationOnce(() => new Promise<Response>((resolve) => { resolveOld = resolve; }));
  fetch.mockResolvedValueOnce(new Response(JSON.stringify(livePage([liveItem(2)]))));
  vi.stubGlobal("fetch", fetch); const view = render(<CollectionLiveOverview active revision={0} />);
  await screen.findByText("LIVE1", { exact: true }); view.rerender(<CollectionLiveOverview active revision={1} />);
  expect(fetch).toHaveBeenCalledTimes(2);
  await userEvent.click(screen.getByRole("button", { name: "Следующие 100 целей live" }));
  await screen.findByText("LIVE2", { exact: true }); expect(fetch.mock.calls[1]![1]?.signal?.aborted).toBe(true);
  await act(async () => { resolveOld(new Response(JSON.stringify(livePage([liveItem(1)], 1)))); await Promise.resolve(); });
  expect(screen.getByText("LIVE2", { exact: true })).toBeInTheDocument(); expect(screen.queryByText("LIVE1", { exact: true })).not.toBeInTheDocument();
});

it("polls live readiness only while active/document-visible and cleans timers and requests on unmount", async () => {
  const { fetch, mutations } = liveFixture(); const view = render(<CollectionLiveOverview active={false} revision={0} />);
  expect(fetch).not.toHaveBeenCalled(); vi.useFakeTimers();
  view.rerender(<CollectionLiveOverview active revision={0} />); await act(async () => { await Promise.resolve(); });
  const first = fetch.mock.calls.length; await act(async () => { await vi.advanceTimersByTimeAsync(3001); }); expect(fetch.mock.calls.length).toBeGreaterThan(first);
  const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
  fireEvent(document, new Event("visibilitychange")); const hidden = fetch.mock.calls.length;
  await act(async () => { await vi.advanceTimersByTimeAsync(9000); }); expect(fetch).toHaveBeenCalledTimes(hidden);
  visibility.mockReturnValue("visible"); fireEvent(document, new Event("visibilitychange")); await act(async () => { await Promise.resolve(); });
  expect(fetch.mock.calls.length).toBeGreaterThan(hidden);
  view.rerender(<CollectionLiveOverview active={false} revision={0} />); const inactive = fetch.mock.calls.length;
  await act(async () => { await vi.advanceTimersByTimeAsync(9000); }); expect(fetch).toHaveBeenCalledTimes(inactive);
  view.unmount(); expect(vi.getTimerCount()).toBe(0); expect(fetch.mock.calls.at(-1)![1]?.signal?.aborted).toBe(true);
  expect(mutations).toEqual([]);
});
