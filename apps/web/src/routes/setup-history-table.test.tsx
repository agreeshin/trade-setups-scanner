import { act, cleanup, fireEvent, render as renderTest, screen, within } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter } from "react-router";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { SetupHistoryTable } from "./setup-history-table";
import { RouteActiveContext } from "./route-active";
import { applyInterfaceSettings, DEFAULT_INTERFACE_SETTINGS } from "../lib/datetime-format";
import type { SetupHistoryFilter } from "../lib/setups-analytics-api";

const filter: SetupHistoryFilter = { algorithmId: "price_volume_spike", fromUnix: 0, toUnix: 1000, q: "", studies: null, hideGateFailed: true };
const row = (id: number) => ({ id, symbol: `WATCH${id}`, exchange: "bybit", algorithmId: "price_volume_spike", openTimeUnix: 120, closeTimeUnix: 180, closePrice: "100", recommendation: null, tradeOutcome: null, params: { saved: 12 }, details: null });
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const page = (id: number, offset = 0) => json({ setups: [row(id)], total: 60, offset, limit: 25, snapshotId: 90 });
const calls: { path: string; signal: AbortSignal | null | undefined }[] = [];
let history: (params: URLSearchParams) => Response | Promise<Response>;
const canonical = "🔴 COIN😀\nАлгоритм: <script>not HTML</script>";
const render = (ui: ReactElement) => renderTest(ui, { wrapper: MemoryRouter });
beforeEach(() => {
  vi.useFakeTimers(); calls.length = 0;
  applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "UTC" });
  history = (params) => page(Number(params.get("offset")) === 0 ? 1 : 2, Number(params.get("offset")));
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    calls.push({ path, signal: init?.signal });
    if (path.includes("/details")) return Promise.resolve(json({ setup: row(Number(path.split("/")[3])), telegramMessage: { text: canonical, entities: [{ type: "code", offset: 3, length: 6 }, { type: "bold", offset: 10, length: 8 }] } }));
    return Promise.resolve(history(new URL(path, "http://fixture").searchParams));
  }));
});
afterEach(() => { cleanup(); applyInterfaceSettings(DEFAULT_INTERFACE_SETTINGS); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });
const settle = async () => { await act(async () => { await vi.advanceTimersByTimeAsync(0); }); };

it("keeps WATCH/null outcomes visible and pins paging and route-return reads to one snapshot", async () => {
  const view = render(<RouteActiveContext.Provider value><SetupHistoryTable filter={filter} /></RouteActiveContext.Provider>);
  await settle();
  expect(screen.getByText("WATCH1")).toBeInTheDocument(); expect(screen.getByText("Неприменимо")).toHaveAttribute("data-slot", "badge");
  expect(screen.getByRole("button", { name: "Открыть график WATCH1" })).toHaveClass("cursor-pointer", "text-primary");
  expect(screen.queryByRole("link", { name: /График/ })).toBeNull();
  expect(screen.queryByText("+0.00R")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Далее" })); await settle();
  expect(screen.getByText("WATCH2")).toBeInTheDocument(); expect(screen.queryByText("WATCH1")).toBeNull();
  expect(new URL(calls.at(-1)!.path, "http://fixture").searchParams.get("snapshotId")).toBe("90");
  view.rerender(<RouteActiveContext.Provider value={false}><SetupHistoryTable filter={filter} /></RouteActiveContext.Provider>);
  view.rerender(<RouteActiveContext.Provider value><SetupHistoryTable filter={filter} /></RouteActiveContext.Provider>); await settle();
  const params = new URL(calls.at(-1)!.path, "http://fixture").searchParams;
  expect(params.get("snapshotId")).toBe("90"); expect(params.get("offset")).toBe("25");
});

it("keeps the previous page on refresh failure and pins the new first page after retry", async () => {
  const view = render(<SetupHistoryTable filter={filter} />); await settle();
  fireEvent.click(screen.getByRole("button", { name: "Далее" })); await settle();
  const refresh = screen.getByRole("button", { name: "Обновить список" });
  history = () => json({}, 503);
  fireEvent.click(refresh); await settle();
  expect(screen.getByRole("alert")).toHaveTextContent("последний подтверждённый список");
  expect(screen.getByText("WATCH2")).toBeInTheDocument();
  history = () => json({ setups: [row(91)], total: 61, offset: 0, limit: 25, snapshotId: 91 });
  fireEvent.click(refresh); await settle();
  expect(calls).toHaveLength(4);
  expect(calls.slice(2).map(call => call.path)).toEqual([calls[0]!.path, calls[0]!.path]);
  expect(screen.getByText("WATCH91")).toBeInTheDocument();
  view.rerender(<SetupHistoryTable filter={filter} revision={1} />); await settle();
  expect(new URL(calls.at(-1)!.path, "http://fixture").searchParams.get("snapshotId")).toBe("91");
});

it("keeps fixed plans, WATCH and adaptive studies separate in the same history page", async () => {
  const fixedRecommendation = { direction: "long", tpPct: 30, slPct: 10, timeShiftMinutes: 90, priceChangePct: 0 };
  const outcome = { status: "unclosed", entryTimeUnix: 180, entryPrice: 100, gateThreshold: null, tpPrice: 70, slPrice: 110,
    closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 300, observedThroughUnix: 300, isFinal: false };
  const setups = [
    { ...row(1), externalName: "Saved <literal>", fixedRecommendation },
    { ...row(2), fixedRecommendation: { ...fixedRecommendation, slPct: null }, tradeOutcome: { ...outcome, riskReturn: 0 } },
    { ...row(3), adaptiveSlotId: 7, recommendation: { direction: "short", studyId: 42 }, fixedRecommendation, tradeOutcome: { ...outcome, tpPrice: 80, slPrice: 104 } },
    { ...row(4), adaptiveGenerationId: 8, fixedRecommendation },
    { ...row(5), fixedRecommendation: { ...fixedRecommendation, direction: "short" }, tradeOutcome: outcome },
  ];
  history = () => json({ setups, total: setups.length, offset: 0, limit: 25, snapshotId: 90 });
  render(<SetupHistoryTable filter={filter} />); await settle();
  expect(screen.getByRole("columnheader", { name: "Алгоритм" })).toBeVisible();
  const item = (id: number) => within(screen.getByText(`WATCH${id}`).closest("tr")!);
  for (const id of [1, 5]) {
    expect(item(id).getByText(id === 1 ? "LONG" : "SHORT")).toBeVisible();
    expect(item(id).getByText("30%")).toBeVisible();
    expect(item(id).getByText("10%")).toBeVisible();
    expect(item(id).queryByText(/№|Неприменимо/)).toBeNull();
  }
  expect(item(1).getByText("Saved <literal>")).toBeVisible();
  expect(item(5).getByText("price_volume_spike")).toBeVisible();
  expect(item(5).getByText("70")).toBeVisible();
  expect(item(5).getByText("110")).toBeVisible();
  for (const id of [2, 4]) {
    expect(item(id).getByText("WATCH")).toBeVisible();
    expect(item(id).getByText("Неприменимо")).toBeVisible();
    expect(item(id).queryByText(/%|0\.00R/)).toBeNull();
  }
  expect(item(3).getByText("SHORT")).toBeVisible();
  expect(item(3).getByText("№42")).toBeVisible();
  expect(item(3).getByText("80")).toBeVisible();
  expect(item(3).queryByText("30%")).toBeNull();
});

it("opens chart navigation from the instrument name without reading the chart catalog", async () => {
  render(<RouteActiveContext.Provider value><SetupHistoryTable filter={filter} /></RouteActiveContext.Provider>);
  await settle();
  fireEvent.click(screen.getByRole("button", { name: "Открыть график WATCH1" }));
  expect(screen.getByRole("dialog", { name: "Переход к графику WATCH1" })).toBeVisible();
  expect(calls).toHaveLength(1);
  fireEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  await settle();
  expect(screen.queryByRole("dialog", { name: "Переход к графику WATCH1" })).not.toBeInTheDocument();
});

it("aborts stale queries and retains last confirmed rows on an operational error", async () => {
  let finish: ((response: Response) => void) | undefined;
  history = () => new Promise<Response>((resolve) => { finish = resolve; });
  const view = render(<SetupHistoryTable filter={filter} />); await settle();
  const oldSignal = calls[0]!.signal;
  history = () => page(2);
  view.rerender(<SetupHistoryTable filter={{ ...filter, q: "new" }} />); await settle();
  expect(oldSignal?.aborted).toBe(true); expect(screen.getByText("WATCH2")).toBeInTheDocument();
  act(() => { finish!(page(1)); }); await settle();
  expect(screen.queryByText("WATCH1")).toBeNull();
  history = () => json({ error: "unavailable" }, 503);
  view.rerender(<SetupHistoryTable filter={{ ...filter, q: "broken" }} />); await settle();
  expect(screen.getByRole("alert")).toHaveTextContent("последний подтверждённый");
  expect(screen.getByText("WATCH2")).toBeInTheDocument(); expect(screen.queryByText("Сетапы не найдены.")).toBeNull();
});

it("renders canonical text/entities safely above saved details, preserves the modal snapshot and restores fallback focus", async () => {
  const view = render(<SetupHistoryTable filter={filter} />); await settle();
  const trigger = screen.getByRole("button", { name: "Подробности WATCH1" }); trigger.focus(); fireEvent.click(trigger); await settle();
  const dialog = screen.getByRole("dialog");
  expect(dialog.querySelector("pre")?.textContent).toBe(canonical);
  expect(dialog.querySelector("code")?.textContent).toBe("COIN😀");
  expect(dialog.querySelector("strong")?.textContent).toBe("Алгоритм");
  expect(dialog.querySelector("script")).toBeNull();
  expect(within(dialog).getByText("saved")).toBeInTheDocument(); expect(within(dialog).getByText("12")).toBeInTheDocument();
  history = () => page(2);
  view.rerender(<SetupHistoryTable filter={{ ...filter, q: "other" }} />); await settle();
  expect(dialog.querySelector("pre")?.textContent).toBe(canonical);
  fireEvent.click(within(dialog).getByRole("button", { name: "Закрыть" })); await settle();
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(screen.getByRole("region", { name: "История сохранённых сетапов" })).toHaveFocus();
  expect(calls.every((call) => call.path.startsWith("/v1/setups?") || call.path.endsWith("/details"))).toBe(true);
});
