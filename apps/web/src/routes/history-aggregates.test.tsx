import { afterEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HistoryAggregates } from "./history-aggregates";
import { applyInterfaceSettings, DEFAULT_INTERFACE_SETTINGS } from "../lib/datetime-format";
import type { SavedAggregate } from "../lib/aggregate-api";

const instruments = [{ id: 3, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active" }];
const job = { id: "514b7de4-6748-4119-9a4d-812c13d299ea", instrumentId: 3, kind: "history", timeframes: ["2m"], fromUnix: 1767225600, toUnix: 1767312000,
  effectiveFromUnix: 1767225600, effectiveToUnix: 1767312000, cursorUnix: 1767225600, status: "queued", error: null, createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z" };
const head: SavedAggregate = { instrumentId: 3, timeframe: "1h", openTimeUnix: 1767225600, endTimeUnix: 1767229200,
  candle: { open: "1.000000000000000001", high: "2", low: "1", close: "2", volume: "3", quoteTurnover: "4" },
  timeClosed: false, realComplete: false, realMinutes: 1, expectedMinutes: 60, dataThroughUnix: null, maxMinuteUnix: 1767225720,
  quality: { incompleteReasons: ["missing_first_minute"], missingMinutes: 59, noTradeMinutes: 0 }, provenance: { source: "canonical_closed_1m", version: 1 },
  computedAt: "2026-01-01T00:03:00Z", materializationAgeSeconds: 1000, sourceLagSeconds: null, revision: "1", current: true, liveEnabled: false, stale: true };
afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals(); vi.restoreAllMocks(); applyInterfaceSettings(DEFAULT_INTERFACE_SETTINGS); });

const isRead = (url: string) => /\/(candles|coverage)\?/.test(url);
function fixture(options: { failedHistoryAck?: boolean; readError?: boolean; jobsError?: boolean; emptyCoverage?: boolean } = {}) {
  const mutations: { path: string; body: Record<string, unknown> }[] = [];
  let liveEnabled = false;
  const fetch = vi.fn(async (url: string, init?: RequestInit) => {
    await Promise.resolve();
    const path = url.replace(/^https?:\/\/[^/]+/, "");
    const parsed = new URL(path, "http://fixture");
    if (init?.method === "POST" || init?.method === "PUT") {
      if (typeof init.body !== "string") throw new Error("Expected JSON body");
      const body = JSON.parse(init.body) as Record<string, unknown>; mutations.push({ path, body });
      if (path === "/v1/history/aggregates/targets/3") { liveEnabled = body.enabled === true; return new Response(JSON.stringify({ targets: [] })); }
      if (path.endsWith("/cancel")) return new Response(JSON.stringify({ job: { ...job, status: "cancelled" } }));
      if (options.failedHistoryAck && mutations.filter((item) => item.path.endsWith("/jobs")).length === 1) throw new Error("Ответ потерян");
      return new Response(JSON.stringify({ job }), { status: 202 });
    }
    if (parsed.pathname.endsWith("/targets")) return new Response(JSON.stringify({ targets: [{ instrumentId: 3, timeframe: "2m", enabled: liveEnabled, revision: "1", updatedAt: "2026-01-01T00:00:00Z" }] }));
    if (parsed.pathname.endsWith("/jobs")) return new Response(JSON.stringify({ jobs: [job] }), { status: options.jobsError ? 503 : 200 });
    if (parsed.pathname.endsWith("/status")) return new Response(JSON.stringify({ pendingJobs: 1, dirtyInstruments: 1, dirtyBytes: 100, oldestDirtyAt: "2026-01-01T00:00:00Z" }));
    if (isRead(path)) return new Response(JSON.stringify({
      candles: options.emptyCoverage && parsed.pathname.endsWith("/coverage") && parsed.searchParams.get("includePartial") === "true"
        ? [{ ...head, candle: null, current: false, timeClosed: true, realMinutes: 0, maxMinuteUnix: null, quality: { incompleteReasons: ["no_real_minutes"], missingMinutes: 60, noTradeMinutes: 0 } }] : [],
      heads: parsed.searchParams.get("includeCurrent") === "true" ? [head] : [], snapshot: { epoch: "epoch", revision: "4" }, nextCursorUnix: null, checkedAt: "2026-01-01T00:00:00Z",
    }), { status: options.readError ? 409 : 200 });
    throw new Error(`Unexpected request: ${path}`);
  });
  vi.stubGlobal("fetch", fetch); return { fetch, mutations };
}
async function selectInstrument() { await userEvent.selectOptions(screen.getByLabelText("Инструмент старших свечей"), "3"); await screen.findByRole("switch", { name: "Live 2m" }); }
function dates() {
  fireEvent.change(screen.getByLabelText("Начало агрегации"), { target: { value: "2026-01-01T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец агрегации"), { target: { value: "2026-01-02T00:00" } });
}
it("loads saved state without mutation, defaults all 11 periods, and saves an individual live choice only on explicit toggle", async () => {
  const { mutations } = fixture(); render(<HistoryAggregates instruments={instruments} active />);
  expect(mutations).toEqual([]); await selectInstrument();
  expect(screen.getByRole("button", { name: "Заполнить старшую историю (11)" })).toBeDisabled();
  expect(mutations).toEqual([]); expect(screen.getByText(/Выбор сам по себе ничего не запускает/)).toBeInTheDocument();
  await userEvent.click(screen.getByRole("switch", { name: "Live 2m" }));
  await screen.findByText(/Live-агрегация сохранена/); expect(mutations).toEqual([{ path: "/v1/history/aggregates/targets/3", body: { timeframes: ["2m"], enabled: true } }]);
  await waitFor(() => expect(screen.getByRole("switch", { name: "Live 2m" })).toBeChecked());
  expect(screen.getByText(/исходный сбор не включён автоматически/)).toBeInTheDocument();
});
it("keeps one idempotency key after a lost ACK, retries only by explicit command, and supports cancellation", async () => {
  const { mutations } = fixture({ failedHistoryAck: true }); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  expect(mutations).toEqual([]);
  await userEvent.click(screen.getByRole("button", { name: "Заполнить старшую историю (11)" }));
  await screen.findByText("Ответ потерян"); expect(mutations).toHaveLength(1);
  await userEvent.click(screen.getByRole("button", { name: "Заполнить старшую историю (11)" }));
  await screen.findByText(/Историческое задание .* принято/); expect(mutations).toHaveLength(2);
  expect(mutations[0]!.body.idempotencyKey).toBe(mutations[1]!.body.idempotencyKey);
  expect(mutations[0]!.body.timeframes).toEqual(["2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"]);
  expect(mutations.every((item) => !item.path.includes("collection-targets"))).toBe(true);
  await userEvent.click(screen.getByRole("button", { name: `Отменить агрегацию ${job.id}` }));
  await screen.findByText(/сохранённые свечи не удалены/); expect(mutations.at(-1)!.path).toBe(`/v1/history/aggregates/jobs/${job.id}/cancel`);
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
  expect(mutations).toEqual([]); reads = fetch.mock.calls.filter(([url]) => isRead(url)); expect(reads.at(-1)![0]).toContain("includeCurrent=true");
});
it("shows saved empty coverage only after partial opt-in, without fabricated prices", async () => {
  const { mutations } = fixture({ emptyCoverage: true }); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  await screen.findByText(/Подходящих сохранённых исторических свечей нет/);
  expect(screen.queryByText("Реальных цен нет; свеча не создана.")).not.toBeInTheDocument();
  await userEvent.click(screen.getByLabelText("Показывать неполные свечи"));
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText("Реальных цен нет; свеча не создана.")).toBeInTheDocument();
  expect(screen.getByText("0 / 60 реальных минут")).toBeInTheDocument(); expect(screen.getByText("нет реальных минут")).toBeInTheDocument();
  expect(screen.queryByText(/O 1.000000000000000001/)).not.toBeInTheDocument(); expect(mutations).toEqual([]);
});
it("reports read/job failures as unknown, not zero rows or complete coverage", async () => {
  fixture({ readError: true, jobsError: true }); render(<HistoryAggregates instruments={instruments} active />); await selectInstrument(); dates();
  expect(await screen.findByText(/Задания неизвестны/)).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Прочитать сохранённые свечи" }));
  expect(await screen.findByText(/Качество и свежесть неизвестны/)).toBeInTheDocument();
  expect(screen.queryByText(/Подходящих сохранённых исторических свечей нет/)).not.toBeInTheDocument();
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
});
