import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { StrictMode } from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { Link, MemoryRouter, useLocation, useNavigate } from "react-router";
import { ChartPage } from "./chart-page";
import { RouteActiveContext } from "./route-active";
import { chartSetupContextFixture } from "../../test/chart-setup-context-fixture";
import type { ChartAdapter, ChartAdapterOptions, ChartStatus } from "../lib/chart-adapter";
import type { ChartIndicator } from "../lib/chart-indicators";
import { DEFAULT_RSI_PANEL_RATIO, MAX_WORKSPACE_RESPONSE_BYTES, defaultDrawingStyle, type ChartWorkspace, type ChartWorkspaceOperation } from "../lib/chart-workspace";
import { bucketAt } from "../lib/chart-api";
import { setupChartNavigation } from "../lib/chart-setup-context";
import { setupChartPath, setupChartWindow } from "../lib/setup-chart-navigation";

type Tools = Parameters<ChartAdapter["setTools"]>;
const engine = vi.hoisted(() => ({ indicatorRetries: 0, instances: [] as { tools?: Tools; instrumentId: number; timeframe: string; options: ChartAdapterOptions; disposed: boolean; active: boolean; indicators: readonly ChartIndicator[]; indicatorRatio: number; report: (status: ChartStatus) => void }[] }));
vi.mock("../lib/chart-adapter", () => ({ ChartAdapter: class {
  private readonly item: typeof engine.instances[number];
  constructor(_host: HTMLElement, _tooltip: HTMLElement, instrumentId: number, timeframe: string, report: (status: ChartStatus) => void, options: ChartAdapterOptions) {
    this.item = { instrumentId, timeframe, options, disposed: false, active: false, indicators: [], indicatorRatio: 0.25, report }; engine.instances.push(this.item); report({ kind: "ready", count: 1 });
  }
  setActive(active: boolean) { this.item.active = active; if (active && this.item.options.initialView) this.item.options.onViewChange?.(this.item.options.initialView); }
  setIndicators(indicators: readonly ChartIndicator[]) { this.item.indicators = indicators; }
  setTools(...tools: Tools) { this.item.tools = tools; }
  setIndicatorRatio(ratio: number) { this.item.indicatorRatio = ratio; }
  retryIndicators() { engine.indicatorRetries += 1; }
  dispose() { this.item.disposed = true; }
} }));
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const workspace: ChartWorkspace = { revision: 7, selectedInstrumentId: 1, pins: [{ instrumentId: 1, color: "#123456" }], indicators: [], rsiPanelRatio: 0.3,
  views: { 1: { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 80, max: 150 } } } };
const directView = { from: 1_796_022_000, to: 1_796_028_000, priceRange: null };
const directSearch = (patch: Record<string, string> = {}) => `?${new URLSearchParams({ instrumentId: "2", tf: "5m", from: String(directView.from), to: String(directView.to), ...patch })}`;
const personalIndicator = (length = 14, visible = true): ChartIndicator => ({ computation: { instanceId: `personal-rsi-${length}`, definitionId: "rsi-wilder", version: 1, params: { length } }, visible,
  presentation: { color: "#aabbcc", width: 3, lineStyle: "dashed", overbought: 75.5, oversold: 24.5 } });
const personalDocument = (length = 14, rsiPanelRatio = 0.41): ChartWorkspace => ({ ...workspace, indicators: [personalIndicator(length), personalIndicator(28, false)], rsiPanelRatio,
  views: { ...workspace.views, 2: { timeframe: "1h", from: null, to: null, priceRange: { min: 10, max: 20 } } } });
const catalog = [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }, { id: 2, exchange: "other", category: "linear", symbol: "ETHUSDT", status: "Trading" }];
const calls: { path: string; init?: RequestInit }[] = [];
let contextResponse: (id: number) => Response | Promise<Response>;
let catalogResponse: () => Response | Promise<Response>;
let workspaceResponse: (init?: RequestInit) => Response | Promise<Response>;
beforeEach(() => {
  engine.instances.length = 0; engine.indicatorRetries = 0; calls.length = 0; contextResponse = (id) => json(chartSetupContextFixture(id)); catalogResponse = () => json({ instruments: catalog });
  workspaceResponse = () => json(workspace);
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    calls.push({ path, ...(init ? { init } : {}) });
    if (path.startsWith("/v1/chart/setup-context/")) return Promise.resolve(contextResponse(Number(path.split("/").at(-1))));
    if (path === "/v1/chart/workspace") return Promise.resolve(workspaceResponse(init));
    if (path === "/v1/instruments") return Promise.resolve(catalogResponse());
    return Promise.resolve(json({}));
  }));
});
afterEach(() => { cleanup(); expect(engine.instances.every((item) => item.disposed)).toBe(true); vi.unstubAllGlobals(); });
function Harness() {
  const location = useLocation(); const navigate = useNavigate(); const active = location.pathname === "/chart";
  return <><Link to="/chart?setupId=41&instrumentId=1&tf=bad&from=no&to=0">Saved41</Link><Link to="/chart?setupId=42">Saved42</Link><Link to="/other">Away</Link>
    <Link to={`/chart${directSearch()}`}>Direct2</Link><Link to={`/chart${directSearch({ instrumentId: "1" })}`}>Direct1</Link>
    <Link to={`/chart${directSearch({ from: String(directView.from + 300) })}`}>DirectFrom</Link><Link to={`/chart${directSearch({ to: String(directView.to + 300) })}`}>DirectTo</Link>
    <button onClick={() => { void navigate(-1); }}>Back</button><button onClick={() => { void navigate(1); }}>Forward</button>
    <output aria-label="Current URL">{location.pathname}{location.search}</output><RouteActiveContext.Provider value={active}><div hidden={!active}><ChartPage /></div></RouteActiveContext.Provider></>;
}
const mount = (url: string) => render(<MemoryRouter initialEntries={[url]}><Harness /></MemoryRouter>);
const mutations = () => calls.filter(({ init }) => init?.method === "PATCH");
const workspaceCalls = () => calls.filter(({ path }) => path === "/v1/chart/workspace");
const acceptedWorkspace = (revision = 8): ChartWorkspace => ({ ...workspace, revision, selectedInstrumentId: 2, views: { ...workspace.views, 2: { timeframe: "5m", ...directView } } });
const personalReadSettled = () => waitFor(() => expect(screen.queryByRole("status", { name: "Чтение личных индикаторов" })).toBeNull());

it("centers the magnifier even on the current timeframe and restores cursor without losing drawings", async () => {
  const drawings = [{ ...defaultDrawingStyle("horizontal"), id: "level1", kind: "horizontal" as const, color: "#123456", points: [{ time: 1796028123, price: 99 }] }];
  const server = { ...workspace, drawingsByInstrument: { 1: drawings } };
  workspaceResponse = (init) => {
    if (init?.method !== "PATCH") return json(server);
    const body = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation };
    const { operation } = body;
    if (operation.kind !== "view") throw new Error("Unexpected operation");
    return json({ ...server, revision: 8, views: { 1: operation.view } });
  };
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT/ });
  const item = engine.instances.at(-1)!;
  expect(screen.getByLabelText("Таймфрейм лупы")).toHaveValue("1m");
  fireEvent.click(screen.getByRole("button", { name: "Линии" }));
  fireEvent.click(screen.getByRole("button", { name: "Горизонтальный луч" }));
  expect(item.tools?.[0]).toBe("horizontalRay");
  fireEvent.keyDown(window, { key: "Escape" });
  expect(item.tools?.[0]).toBe("cursor");
  fireEvent.click(screen.getByRole("button", { name: "Линии" }));
  fireEvent.click(screen.getByRole("button", { name: "Отрезок" }));
  fireEvent.click(screen.getByRole("button", { name: "Лупа" }));
  expect(item.tools?.[0]).toBe("zoom"); expect(mutations()).toHaveLength(0);
  act(() => { item.tools![2](1796028123, 104, { from: 1796028000, to: 1796040000, priceRange: { min: 90, max: 110 } }); item.tools![4](); });
  await waitFor(() => expect(item.disposed).toBe(true));
  const next = engine.instances.at(-1)!;
  expect(next.options.initialView).toEqual({ from: 1796022153, to: 1796034153, priceRange: { min: 94, max: 114 } });
  expect(next.tools?.slice(0, 2)).toEqual(["cursor", drawings]); expect(mutations()).toHaveLength(1);
});

it("persists the separate zoom target and completed drawings only for the current instrument", async () => {
  let server = workspace;
  workspaceResponse = (init) => {
    if (init?.method === "PATCH") {
      const { operation } = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation };
      if (operation.kind === "zoomTimeframe") server = { ...server, zoomTimeframe: operation.zoomTimeframe };
      else if (operation.kind === "drawings") server = { ...server, drawingsByInstrument: { [operation.instrumentId]: operation.drawings } };
      else if (operation.kind === "view") server = { ...server, views: { [operation.instrumentId]: operation.view } };
      else throw new Error("Unexpected operation");
      server = { ...server, revision: server.revision + 1 };
    }
    return json(server);
  };
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT/ });
  fireEvent.change(screen.getByLabelText("Таймфрейм лупы"), { target: { value: "5m" } });
  await waitFor(() => expect(server.zoomTimeframe).toBe("5m"));
  expect(screen.getByLabelText("Таймфрейм")).toHaveValue("1m");
  const item = engine.instances.at(-1)!;
  const drawings = [{ ...defaultDrawingStyle("trend"), id: "line1", kind: "trend" as const, color: "#abcdef", points: [{ time: 1796028123, price: 90 }, { time: 1796028200, price: 93 }] }];
  fireEvent.click(screen.getByRole("button", { name: "Линии" }));
  fireEvent.click(screen.getByRole("button", { name: "Отрезок" }));
  act(() => { item.tools![3](drawings); item.tools![4](); });
  await waitFor(() => expect(server.drawingsByInstrument).toEqual({ 1: drawings }));
  expect(engine.instances).toHaveLength(1);
  fireEvent.click(screen.getByRole("button", { name: "Лупа" }));
  act(() => { item.tools![2](1796028123, 104, { from: 1796028000, to: 1796040000, priceRange: { min: 90, max: 110 } }); item.tools![4](); });
  await waitFor(() => expect(server.views[1]?.timeframe).toBe("5m"));
  expect(engine.instances.at(-1)?.tools?.[1]).toEqual(drawings);
  expect(server.views[1]).toEqual({ timeframe: "5m", from: 1795998273, to: 1796058273, priceRange: { min: 94, max: 114 } });
});

it("offers only seven drawing tools in three groups, each mutually exclusive with zoom", async () => {
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT/ });
  for (const [group, tools] of [
    ["Линии", [["Отрезок", "trend"], ["Горизонтальная линия", "horizontal"], ["Горизонтальный луч", "horizontalRay"]]],
    ["Позиции", [["Short Position", "shortPosition"], ["Long Position", "longPosition"]]],
    ["Измерения", [["Price Range", "priceRange"], ["Date Range", "dateRange"]]],
  ] as const) {
    for (const [name, kind] of tools) {
      fireEvent.click(screen.getByRole("button", { name: "Лупа" }));
      fireEvent.click(screen.getByRole("button", { name: group }));
      expect(screen.getByRole("dialog", { name: group }).querySelectorAll("button")).toHaveLength(tools.length);
      fireEvent.click(screen.getByRole("button", { name }));
      expect(engine.instances.at(-1)?.tools?.[0]).toBe(kind);
      expect(screen.getByRole("button", { name: "Лупа" })).toHaveAttribute("aria-pressed", "false");
    }
  }
  expect(mutations()).toHaveLength(0);
});

it("updates only the selected drawing and its kind defaults; selection and deletion do not replace defaults", async () => {
  const initial = defaultDrawingStyle("horizontal");
  const drawings = [90, 100].map((price) => ({ ...initial, id: `level${price}`, kind: "horizontal" as const, points: [{ time: 1796028123, price }] }));
  let server: ChartWorkspace = { ...workspace, drawingsByInstrument: { 1: drawings }, drawingDefaults: { trend: defaultDrawingStyle("trend") } };
  workspaceResponse = (init) => {
    if (init?.method === "PATCH") {
      const { operation } = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation };
      if (operation.kind !== "drawings") throw new Error("Unexpected operation");
      server = { ...server, revision: server.revision + 1, drawingsByInstrument: { 1: operation.drawings }, drawingDefaults: { ...server.drawingDefaults, ...operation.defaults } };
    }
    return json(server);
  };
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT/ });
  const item = engine.instances.at(-1)!;
  act(() => { item.tools![7]!("level100"); });
  expect(screen.queryByLabelText("Цвет зоны цели")).toBeNull();
  expect(mutations()).toHaveLength(0);
  fireEvent.change(screen.getByLabelText("Цвет линии"), { target: { value: "#ca1234" } });
  fireEvent.change(screen.getByLabelText("Толщина линии"), { target: { value: "5" } });
  fireEvent.change(screen.getByLabelText("Тип линии"), { target: { value: "dotted" } });
  const style = { ...initial, color: "#ca1234", width: 5, lineStyle: "dotted" };
  await waitFor(() => expect(server.drawingDefaults).toEqual({ trend: defaultDrawingStyle("trend"), horizontal: style }));
  expect(server.drawingsByInstrument?.[1]).toEqual([drawings[0], { ...drawings[1], ...style }]);
  const count = mutations().length;
  act(() => { item.tools![7]!("level90"); });
  expect(screen.getByLabelText("Цвет линии")).toHaveValue(initial.color);
  expect(item.tools![5]?.horizontal).toEqual(style); expect(mutations()).toHaveLength(count);
  fireEvent.click(screen.getByRole("button", { name: "Удалить выбранную фигуру" }));
  await waitFor(() => expect(server.drawingsByInstrument?.[1]).toEqual([{ ...drawings[1], ...style }]));
  expect(server.drawingDefaults?.horizontal).toEqual(style); expect(screen.queryByLabelText("Стиль фигуры")).toBeNull();
});

it.each(["/chart?setupId=41", `/chart${directSearch()}`])("does not bind editing tools to context %s", async (url) => {
  mount(url); await screen.findByRole("img");
  expect(screen.queryByLabelText("Инструменты рисования")).toBeNull(); expect(screen.queryByLabelText("Лупа")).toBeNull();
  expect(engine.instances.at(-1)?.tools).toBeUndefined(); expect(mutations()).toHaveLength(0);
});

it("shows historical progress beside already available candles, then removes it", async () => {
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ });
  const item = engine.instances.at(-1)!;
  act(() => { item.report({ kind: "loading", count: 1, history: { loadedBuckets: 200, totalBuckets: 600 } }); });
  expect(screen.getByRole("status", { name: "Прогресс истории" })).toHaveTextContent("Проверено 200 из 600 периодов");
  expect(screen.getByRole("img", { name: /ETHUSDT/ })).toBeVisible();
  act(() => { item.report({ kind: "ready", count: 600 }); });
  expect(screen.queryByRole("status", { name: "Прогресс истории" })).toBeNull();
});

it("shows only the available saved coverage summary and distinct empty reasons", async () => {
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); const item = engine.instances.at(-1)!;
  act(() => { item.report({ kind: "ready", count: 0, coverage: { status: "observed_only", missingMinutes: 3, noTradeMinutes: 7, incompleteBars: 2, unknownRanges: [{ from: directView.from, to: directView.to }] } }); });
  expect(screen.getByRole("status", { name: "Покрытие текущего окна" })).toHaveTextContent("Отсутствует минут: 3 · Подтверждённое отсутствие торговли: 7 мин · Неполных сохранённых свечей: 2 · Неизвестное покрытие: 1 интервалов");
  act(() => { item.report({ kind: "ready", count: 0, emptyReason: "В выбранном окне сохранено подтверждённое отсутствие торговли." }); });
  expect(screen.getByText("В выбранном окне сохранено подтверждённое отсутствие торговли.", { exact: false })).toBeVisible();
  expect(screen.queryByRole("status", { name: "Покрытие текущего окна" })).toBeNull();
});

it.each(["valid", "missing"])("direct personal workspace GET waits for exact %s catalog resolution", async (kind) => {
  let finish!: (response: Response) => void; catalogResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); mount(`/chart${directSearch()}`);
  await waitFor(() => expect(calls).toHaveLength(1)); expect(workspaceCalls()).toHaveLength(0); expect(engine.instances).toHaveLength(0);
  await act(async () => { finish(json({ instruments: kind === "valid" ? catalog : [catalog[0]] })); await Promise.resolve(); });
  if (kind === "valid") { await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled(); expect(workspaceCalls()).toHaveLength(1); }
  else { expect(await screen.findByRole("alert")).toHaveTextContent("ID 2 отсутствует"); expect(workspaceCalls()).toHaveLength(0); }
  expect(mutations()).toHaveLength(0);
});
it("merges only personal instances/presentation and RSI ratio into the exact direct view with no writer/live or persistence from gestures/indicator retry", async () => {
  const document = personalDocument(); workspaceResponse = () => json(document);
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); const item = engine.instances.at(-1)!;
  expect(item.indicators).toEqual(document.indicators); expect(item.options.initialView).toEqual(directView); expect(item.instrumentId).toBe(2); expect(item.timeframe).toBe("5m"); expect(item.options.exactInitialView).toBe(true); expect(item.options.live).toBe(false);
  expect(screen.queryByLabelText("Закреплённые инструменты")).toBeNull(); expect(screen.queryByRole("button", { name: "Индикаторы" })).toBeNull();
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.47); item.report({ kind: "ready", count: 1, indicators: { kind: "error", error: "indicator_resource_limit" } }); });
  fireEvent.click(screen.getByRole("button", { name: "Повторить индикаторы" })); expect(engine.indicatorRetries).toBe(1); expect(workspaceCalls()).toHaveLength(1); expect(mutations()).toHaveLength(0); expect(engine.instances).toHaveLength(1);
  expect(workspaceCalls()[0]!.init?.credentials).toBe("same-origin"); expect(new Headers(workspaceCalls()[0]!.init?.headers).get("x-platform-request")).toBe("1");
});
it("keeps all-hidden personal instances hidden without showing an indicator status or changing the direct identity", async () => {
  workspaceResponse = () => json({ ...workspace, indicators: [personalIndicator(28, false)], rsiPanelRatio: 0.35 });
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.35));
  expect(engine.instances.at(-1)!.indicators).toEqual([personalIndicator(28, false)]); expect(screen.queryByLabelText("Состояние индикаторов")).toBeNull(); expect(engine.instances.at(-1)!.options.initialView).toEqual(directView); expect(mutations()).toHaveLength(0);
});
it("keeps candles mounted with empty/default settings after an initial workspace failure, then retries only the personal snapshot", async () => {
  workspaceResponse = () => json({}, 503); mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ });
  expect(await screen.findByRole("alert", { name: "Личные индикаторы" })).toHaveTextContent("503"); const item = engine.instances.at(-1)!;
  expect(item.indicators).toEqual([]); expect(item.indicatorRatio).toBe(DEFAULT_RSI_PANEL_RATIO); expect(item.options.initialView).toEqual(directView); expect(item.active).toBe(true);
  workspaceResponse = () => json(personalDocument()); fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(item.indicatorRatio).toBe(0.41));
  expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull(); expect(item.indicators).toEqual(personalDocument().indicators); expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false);
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/chart/workspace", "/v1/chart/workspace"]); expect(mutations()).toHaveLength(0);
});
it.each(["malformed", "oversized"])("fails open without weakening bounded parsing for a %s personal workspace response", async (kind) => {
  workspaceResponse = () => kind === "malformed" ? json({ ...workspace, indicators: [personalIndicator(0)] }) : new Response("x".repeat(MAX_WORKSPACE_RESPONSE_BYTES + 1));
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); expect(await screen.findByRole("alert", { name: "Личные индикаторы" })).toHaveTextContent(kind === "malformed" ? "invalid_chart_workspace_indicators" : "лимит размера");
  expect(engine.instances.at(-1)!.options.initialView).toEqual(directView); expect(engine.instances.at(-1)!.indicatorRatio).toBe(DEFAULT_RSI_PANEL_RATIO); expect(workspaceCalls()).toHaveLength(1); expect(mutations()).toHaveLength(0);
});
it("retains the last good personal snapshot on failed reactivation/retry, and waits for a new resolved catalog before rereading workspace", async () => {
  workspaceResponse = () => json(personalDocument()); mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); const item = engine.instances.at(-1)!;
  fireEvent.click(screen.getByText("Away")); let finishCatalog!: (response: Response) => void; catalogResponse = () => new Promise<Response>((resolve) => { finishCatalog = resolve; }); workspaceResponse = () => json({}, 503);
  fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(calls.filter(({ path }) => path === "/v1/instruments")).toHaveLength(2)); expect(workspaceCalls()).toHaveLength(1); expect(screen.getByRole("button", { name: "Принять в рабочее место" })).toBeDisabled();
  await act(async () => { finishCatalog(json({ instruments: catalog })); await Promise.resolve(); }); expect(await screen.findByRole("alert", { name: "Личные индикаторы" })).toHaveTextContent("последние успешно прочитанные");
  expect(item.indicators).toEqual(personalDocument().indicators); expect(item.indicatorRatio).toBe(0.41); expect(workspaceCalls()).toHaveLength(2);
  fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(workspaceCalls()).toHaveLength(3)); await personalReadSettled(); expect(item.indicators).toEqual(personalDocument().indicators); expect(item.indicatorRatio).toBe(0.41);
  workspaceResponse = () => json(personalDocument(35, 0.33)); fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(item.indicatorRatio).toBe(0.33)); expect(item.indicators).toEqual(personalDocument(35, 0.33).indicators);
  expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false); expect(mutations()).toHaveLength(0); expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull();
});
it.each(["replace", "inactive", "unmount"])("aborts a personal read on %s and isolates its late snapshot", async (mode) => {
  let finish!: (response: Response) => void; workspaceResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); const rendered = mount(`/chart${directSearch()}`);
  await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(workspaceCalls()).toHaveLength(1)); const signal = workspaceCalls()[0]!.init?.signal; workspaceResponse = () => json(personalDocument(35, 0.33));
  if (mode === "replace") fireEvent.click(screen.getByText("DirectFrom")); else if (mode === "inactive") fireEvent.click(screen.getByText("Away")); else rendered.unmount(); expect(signal?.aborted).toBe(true);
  if (mode === "replace") await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.33));
  await act(async () => { finish(json(personalDocument())); await Promise.resolve(); });
  if (mode === "inactive") { fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.33)); }
  if (mode !== "unmount") { expect(engine.instances.at(-1)!.indicators).toEqual(personalDocument(35, 0.33).indicators); expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull(); }
  expect(workspaceCalls()).toHaveLength(mode === "unmount" ? 1 : 2); expect(mutations()).toHaveLength(0);
});
it("acceptance starts a distinct fresh GET even while the passive personal snapshot is pending", async () => {
  let finishPersonal!: (response: Response) => void; let reads = 0;
  workspaceResponse = (init) => init?.method === "PATCH" ? json(acceptedWorkspace(42)) : ++reads === 1 ? new Promise<Response>((resolve) => { finishPersonal = resolve; }) : json({ ...workspace, revision: 41 });
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(workspaceCalls()).toHaveLength(1)); fireEvent.click(screen.getByRole("button", { name: "Принять в рабочее место" }));
  await waitFor(() => expect(screen.getByRole("status", { name: "Принятие вида" })).toHaveTextContent("Вид принят")); expect(workspaceCalls().map(({ init }) => init?.method ?? "GET")).toEqual(["GET", "GET", "PATCH"]); expect((JSON.parse(mutations()[0]!.init!.body as string) as { revision: number }).revision).toBe(41);
  await act(async () => { finishPersonal(json(personalDocument())); await Promise.resolve(); }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); expect(engine.instances.at(-1)!.options.initialView).toEqual(directView); expect(engine.instances.at(-1)!.options.live).toBe(false); expect(mutations()).toHaveLength(1);
});

it("accepts the frozen direct view only on click, single-flight, with accessible success and no navigation or indicator/live activation", async () => {
  let finish!: (response: Response) => void; let reads = 0; workspaceResponse = (init) => init?.method === "PATCH" ? new Promise<Response>((resolve) => { finish = resolve; }) : json({ ...workspace, revision: ++reads === 1 ? 7 : 41 });
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances).toHaveLength(1)); const item = engine.instances.at(-1)!;
  await personalReadSettled(); const button = screen.getByRole("button", { name: "Принять в рабочее место" }); expect(workspaceCalls()).toHaveLength(1); expect(mutations()).toHaveLength(0);
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); button.click(); button.click(); });
  expect(await screen.findByRole("status", { name: "Принятие вида" })).toHaveTextContent("Чтение актуальной версии"); await waitFor(() => expect(workspaceCalls()).toHaveLength(3)); expect(button).toBeDisabled();
  const patch = workspaceCalls()[2]!.init!; expect(JSON.parse(patch.body as string)).toEqual({ revision: 41, operation: { kind: "acceptView", instrumentId: 2, view: { timeframe: "5m", ...directView } } });
  for (const { init } of workspaceCalls()) { expect(init?.credentials).toBe("same-origin"); expect(new Headers(init?.headers).get("x-platform-request")).toBe("1"); }
  await act(async () => { finish(json(acceptedWorkspace(42))); await Promise.resolve(); });
  expect(screen.getByRole("status", { name: "Принятие вида" })).toHaveTextContent("Вид принят в рабочее место"); expect(button).toBeDisabled(); fireEvent.click(button); expect(workspaceCalls()).toHaveLength(3);
  expect(screen.getByLabelText("Current URL")).toHaveTextContent(`/chart${directSearch()}`); expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false); expect(item.options.live).toBe(false); expect(item.indicators).toEqual([]);
  expect(calls.every(({ path }) => ["/v1/instruments", "/v1/chart/workspace"].includes(path))).toBe(true);
});
it("acceptance conflict does not read or replay automatically; a second click starts with the latest revision", async () => {
  let fail = true; let revision = 7;
  workspaceResponse = (init) => init?.method === "PATCH" ? fail ? json({}, 409) : json(acceptedWorkspace(revision + 1)) : json({ ...workspace, revision });
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled(); const button = screen.getByRole("button", { name: "Принять в рабочее место" }); fireEvent.click(button);
  expect(await screen.findByRole("alert", { name: "Принятие вида" })).toHaveTextContent("409"); expect(workspaceCalls()).toHaveLength(3); expect(button).toBeEnabled();
  await act(async () => { await Promise.resolve(); }); expect(workspaceCalls()).toHaveLength(3);
  fail = false; revision = 19; fireEvent.click(button); await waitFor(() => expect(screen.getByRole("status", { name: "Принятие вида" })).toHaveTextContent("Вид принят"));
  expect(workspaceCalls().map(({ init }) => init?.method ?? "GET")).toEqual(["GET", "GET", "PATCH", "GET", "PATCH"]);
  expect(mutations().map(({ init }) => (JSON.parse(init!.body as string) as { revision: number }).revision)).toEqual([7, 19]);
});
it.each(["read", "write"])("acceptance %s failure is actionable and retries only by another explicit click", async (phase) => {
  let fail = true; let reads = 0; workspaceResponse = (init) => init?.method !== "PATCH" && ++reads === 1 ? json(workspace) : fail && (phase === "read" || init?.method === "PATCH") ? json({}, 503) : json(init?.method === "PATCH" ? acceptedWorkspace() : workspace);
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled(); const button = screen.getByRole("button", { name: "Принять в рабочее место" }); fireEvent.click(button);
  expect(await screen.findByRole("alert", { name: "Принятие вида" })).toHaveTextContent("503"); expect(workspaceCalls()).toHaveLength(phase === "read" ? 2 : 3); expect(button).toBeEnabled();
  fail = false; fireEvent.click(button); await waitFor(() => expect(screen.getByRole("status", { name: "Принятие вида" })).toHaveTextContent("Вид принят")); expect(workspaceCalls()).toHaveLength(phase === "read" ? 4 : 5);
});
it.each(["read", "write"])("aborts a pending acceptance %s on context replacement and ignores its late response", async (phase) => {
  let finish!: (response: Response) => void; let reads = 0;
  workspaceResponse = (init) => (init?.method !== "PATCH" ? phase === "read" && ++reads === 2 : true) ? new Promise<Response>((resolve) => { finish = resolve; }) : json(workspace);
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled(); fireEvent.click(screen.getByRole("button", { name: "Принять в рабочее место" }));
  const count = phase === "read" ? 2 : 3; await waitFor(() => expect(workspaceCalls()).toHaveLength(count)); const signal = workspaceCalls().at(-1)!.init?.signal;
  fireEvent.click(screen.getByText("DirectFrom")); await screen.findByRole("img", { name: /ETHUSDT/ }); expect(signal?.aborted).toBe(true);
  await personalReadSettled(); await act(async () => { finish(json(acceptedWorkspace())); await Promise.resolve(); }); expect(workspaceCalls()).toHaveLength(count + 1); expect(screen.queryByRole("status", { name: "Принятие вида" })).toBeNull();
  expect(screen.getByRole("button", { name: "Принять в рабочее место" })).toBeEnabled(); expect(engine.instances.at(-1)!.options.initialView?.from).toBe(directView.from + 300);
});
it.each(["inactive", "unmount"])("aborts acceptance on %s and does not apply its late ACK", async (mode) => {
  let finish!: (response: Response) => void; workspaceResponse = (init) => init?.method === "PATCH" ? new Promise<Response>((resolve) => { finish = resolve; }) : json(workspace);
  const rendered = mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled(); fireEvent.click(screen.getByRole("button", { name: "Принять в рабочее место" })); await waitFor(() => expect(workspaceCalls()).toHaveLength(3)); const signal = workspaceCalls()[2]!.init?.signal;
  if (mode === "inactive") fireEvent.click(screen.getByText("Away")); else rendered.unmount(); expect(signal?.aborted).toBe(true);
  await act(async () => { finish(json(acceptedWorkspace())); await Promise.resolve(); }); expect(workspaceCalls()).toHaveLength(3); expect(screen.queryByRole("status", { name: "Принятие вида" })).toBeNull();
  if (mode === "inactive") { fireEvent.click(screen.getByText("Back")); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(screen.getByRole("button", { name: "Принять в рабочее место" })).toBeEnabled()); }
});
it("ordinary chart restores an explicitly accepted single-bucket view exactly", async () => {
  const to = directView.from + 300; let server: ChartWorkspace = workspace;
  workspaceResponse = (init) => { if (init?.method === "PATCH") server = { ...acceptedWorkspace(), views: { ...workspace.views, 2: { timeframe: "5m", ...directView, to } } }; return json(server); };
  mount(`/chart${directSearch({ to: String(to) })}`); await screen.findByRole("img", { name: /ETHUSDT/ }); fireEvent.click(screen.getByRole("button", { name: "Принять в рабочее место" })); await waitFor(() => expect(screen.getByRole("status", { name: "Принятие вида" })).toHaveTextContent("Вид принят"));
  fireEvent.click(screen.getByRole("link", { name: "Обычное рабочее место" })); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  expect(engine.instances.at(-1)!.options.initialView).toEqual({ ...directView, to }); expect(engine.instances.at(-1)!.options.exactInitialView).toBe(true); expect(server.pins).toEqual(workspace.pins); expect(server.views[1]).toEqual(workspace.views[1]); expect(server.rsiPanelRatio).toBe(workspace.rsiPanelRatio); expect(mutations()).toHaveLength(1);
});
it("does not recreate an accepted single-bucket adapter when real workspace navigation saves a wider view", async () => {
  let server: ChartWorkspace = { ...acceptedWorkspace(), views: { ...workspace.views, 2: { timeframe: "5m", ...directView, to: directView.from + 300 } } };
  workspaceResponse = (init) => {
    if (init?.method === "PATCH") {
      const { operation } = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation }; if (operation.kind !== "view") throw new Error("Unexpected navigation operation");
      server = { ...server, revision: server.revision + 1, views: { ...server.views, [operation.instrumentId]: operation.view } };
    }
    return json(server);
  };
  mount("/chart"); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances).toHaveLength(1)); const item = engine.instances[0]!;
  act(() => { item.options.onViewChange?.({ from: directView.from - 300, to: directView.from + 300, priceRange: null }); });
  await waitFor(() => expect(server.views[2]?.from).toBe(directView.from - 300)); expect(mutations()).toHaveLength(1); expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false); expect(item.active).toBe(true);
});

it("direct chart opens only the exact authorized identity/window with read-only workspace settings and no live or writes", async () => {
  mount(`/chart${directSearch()}&extra=ignored`); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await personalReadSettled();
  const item = engine.instances.at(-1)!;
  expect(item.instrumentId).toBe(2); expect(item.timeframe).toBe("5m"); expect(item.options.initialView).toEqual(directView);
  expect(item.options.live).toBe(false); expect(item.options.exactInitialView).toBe(true); expect(item.indicators).toEqual([]); expect(item.options.savedPosition).toBeUndefined(); expect(item.options.savedCauses).toBeUndefined();
  expect(screen.getByLabelText("Окно прямой ссылки")).toHaveTextContent(`UTC seconds [${directView.from}, ${directView.to})`);
  expect(screen.queryByRole("button", { name: "Индикаторы" })).toBeNull(); expect(screen.queryByLabelText("Закреплённые инструменты")).toBeNull();
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.4); });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/chart/workspace"]); expect(mutations()).toEqual([]);
  expect(calls[0]!.init?.credentials).toBe("same-origin"); expect(new Headers(calls[0]!.init?.headers).get("x-platform-request")).toBe("1");
});
it.each([
  "?instrumentId=2", "?tf=5m", "?from=0&to=600", `${directSearch()}&tf=5m`, `${directSearch()}&instrumentId=2`,
  "?mode=workspace&tf=5m", `?mode=direct${directSearch()}`,
  directSearch({ from: String(directView.from + 1) }), directSearch({ to: String(directView.from + 1001 * 300) }),
  directSearch({ tf: "1w", from: "345600", to: String(345600 + 262 * 604800) }),
])("direct chart rejects invalid query %s before reading any catalog/workspace", async (search) => {
  mount(`/chart${search}`); await screen.findByRole("alert"); expect(engine.instances).toHaveLength(0); expect(calls).toHaveLength(0);
  expect(screen.queryByRole("button", { name: "Принять в рабочее место" })).toBeNull();
});
it.each([
  null, {}, [], { instruments: null }, { instruments: "not-an-array" }, { instruments: [null] },
  { instruments: [{ ...catalog[1], id: "2" }] }, { instruments: [{ ...catalog[1], symbol: "" }] },
  { instruments: [{ ...catalog[1], exchange: null }] }, { instruments: [{ ...catalog[1], category: {} }] },
  { instruments: [catalog[1], catalog[1]] }, { instruments: [catalog[1], { ...catalog[0], id: 0 }] },
])("direct chart fails closed on corrupt or duplicate catalog entries %j", async (data) => {
  catalogResponse = () => json(data); mount(`/chart${directSearch()}`);
  expect(await screen.findByRole("alert")).toHaveTextContent("Некорректный каталог"); expect(engine.instances).toHaveLength(0);
  expect(screen.queryByRole("button", { name: "Принять в рабочее место" })).toBeNull();
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments"]); expect(mutations()).toHaveLength(0);
});
it.each(["missing", "unavailable"])("direct chart explains %s catalog identity and retries without fallback", async (kind) => {
  catalogResponse = () => kind === "missing" ? json({ instruments: [catalog[0]] }) : json({}, 503);
  mount(`/chart${directSearch()}`); expect(await screen.findByRole("alert")).toHaveTextContent(kind === "missing" ? "ID 2 отсутствует" : "HTTP 503");
  expect(screen.queryByRole("button", { name: "Принять в рабочее место" })).toBeNull();
  expect(engine.instances).toHaveLength(0); catalogResponse = () => json({ instruments: catalog });
  fireEvent.click(screen.getByRole("button", { name: "Повторить каталог" })); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await personalReadSettled();
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments", "/v1/chart/workspace"]); expect(engine.instances.at(-1)!.options.initialView).toEqual(directView);
});
it.each(["DirectFrom", "DirectTo"])("direct chart remounts on %s and restores each exact range with Back/Forward", async (link) => {
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances).toHaveLength(1)); const original = engine.instances.at(-1)!;
  const changed = { ...directView, ...(link === "DirectFrom" ? { from: directView.from + 300 } : { to: directView.to + 300 }) };
  fireEvent.click(screen.getByText(link)); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(changed));
  expect(original.disposed).toBe(true); expect(engine.instances).toHaveLength(2);
  fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(directView));
  fireEvent.click(screen.getByText("Forward")); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(changed));
  await personalReadSettled(); expect(engine.instances).toHaveLength(4); expect(calls.every(({ path }) => ["/v1/instruments", "/v1/chart/workspace"].includes(path))).toBe(true); expect(workspaceCalls()).toHaveLength(4); expect(mutations()).toHaveLength(0);
});
it("direct chart restores ordinary workspace through Back/Forward without contextual writes", async () => {
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT, bybit, 1m/ }); const ordinary = engine.instances.at(-1)!;
  fireEvent.click(screen.getByText("Direct2")); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await personalReadSettled();
  expect(ordinary.disposed).toBe(true); expect(engine.instances.at(-1)!.options.initialView).toEqual(directView);
  const directCalls = calls.length;
  act(() => { engine.instances.at(-1)!.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); });
  expect(calls).toHaveLength(directCalls);
  fireEvent.click(screen.getByText("Back")); await screen.findByRole("img", { name: /BTCUSDT, bybit, 1m/ });
  expect(engine.instances.at(-1)!.options.initialView).toEqual(ordinary.options.initialView);
  fireEvent.click(screen.getByText("Forward")); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  expect(engine.instances.at(-1)!.options.initialView).toEqual(directView); expect(mutations()).toHaveLength(0);
  expect(workspace.pins).toEqual([{ instrumentId: 1, color: "#123456" }]);
});
it("direct chart aborts superseded catalog reads and ignores the old identity's late response", async () => {
  let finish!: (response: Response) => void; catalogResponse = () => new Promise<Response>((resolve) => { finish = resolve; });
  mount(`/chart${directSearch()}`); await waitFor(() => expect(calls).toHaveLength(1)); const signal = calls[0]!.init?.signal;
  catalogResponse = () => json({ instruments: catalog }); fireEvent.click(screen.getByText("Direct1"));
  await screen.findByRole("img", { name: /BTCUSDT, bybit, 5m/ }); expect(signal?.aborted).toBe(true);
  await act(async () => { finish(json({ instruments: [{ ...catalog[1], symbol: "STALE" }] })); await Promise.resolve(); });
  expect(screen.queryByRole("img", { name: /STALE|ETHUSDT/ })).toBeNull(); expect(engine.instances).toHaveLength(1);
  await personalReadSettled(); expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments", "/v1/chart/workspace"]);
});
it("direct chart StrictMode effect replay aborts the first catalog read and admits only the current identity", async () => {
  render(<StrictMode><MemoryRouter initialEntries={[`/chart${directSearch()}`]}><Harness /></MemoryRouter></StrictMode>);
  await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await personalReadSettled();
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments", "/v1/chart/workspace"]);
  expect(calls[0]!.init?.signal?.aborted).toBe(true); expect(calls[1]!.init?.signal?.aborted).toBe(false);
  expect(engine.instances.filter((item) => !item.disposed)).toHaveLength(1); expect(engine.instances.every((item) => item.instrumentId === 2)).toBe(true);
});
it("direct chart aborts catalog loading on route inactivity without opening workspace", async () => {
  catalogResponse = () => new Promise<Response>(() => { /* Held until abort. */ }); mount(`/chart${directSearch()}`);
  await waitFor(() => expect(calls).toHaveLength(1)); fireEvent.click(screen.getByText("Away")); expect(calls[0]!.init?.signal?.aborted).toBe(true);
  expect(calls).toHaveLength(1); expect(engine.instances).toHaveLength(0);
});

it("setup personal read waits for a valid available frozen view instead of racing the setup endpoint", async () => {
  let finish!: (response: Response) => void; contextResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); workspaceResponse = () => json(personalDocument()); mount("/chart?setupId=41");
  await waitFor(() => expect(calls).toHaveLength(1)); expect(workspaceCalls()).toHaveLength(0); expect(engine.instances).toHaveLength(0);
  await act(async () => { finish(json(chartSetupContextFixture())); await Promise.resolve(); }); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41));
  expect(calls.map(({ path }) => path)).toEqual(["/v1/chart/setup-context/41", "/v1/chart/workspace"]); expect(workspaceCalls()[0]!.init?.credentials).toBe("same-origin"); expect(new Headers(workspaceCalls()[0]!.init?.headers).get("x-platform-request")).toBe("1"); expect(mutations()).toHaveLength(0);
});
it("setup personal read failure/retry leaves saved candles mounted without position/causes and never persists computation retry or gestures", async () => {
  workspaceResponse = () => json({}, 503); mount("/chart?setupId=41"); await screen.findByRole("img", { name: /ETHUSDT/ }); expect(await screen.findByRole("alert", { name: "Личные индикаторы" })).toHaveTextContent("503");
  const item = engine.instances.at(-1)!; const savedCauses = item.options.savedCauses; const savedPosition = item.options.savedPosition;
  expect(item.indicators).toEqual([]); expect(item.indicatorRatio).toBe(DEFAULT_RSI_PANEL_RATIO); expect(savedCauses).toBeUndefined(); expect(savedPosition).toBeUndefined(); expect(item.options.live).toBe(false); expect(item.options.exactInitialView).toBe(true);
  workspaceResponse = () => json(personalDocument()); fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(item.indicatorRatio).toBe(0.41));
  expect(item.indicators).toEqual(personalDocument().indicators); expect(item.options.savedCauses).toBe(savedCauses); expect(item.options.savedPosition).toBe(savedPosition); expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false);
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.45); item.report({ kind: "ready", count: 1, indicators: { kind: "error", error: "indicator_resource_limit" } }); });
  fireEvent.click(screen.getByRole("button", { name: "Повторить индикаторы" })); expect(engine.indicatorRetries).toBe(1); expect(workspaceCalls()).toHaveLength(2); expect(mutations()).toHaveLength(0); expect(screen.queryByRole("button", { name: "Принять в рабочее место" })).toBeNull();
  expect(screen.getByLabelText("Текущий пользовательский слой")).toHaveTextContent("не доказанная причина исторического сетапа"); expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull();
});
it("setup reactivation revalidates frozen context before workspace GET and retains the last good personal layer after failed refresh/retry", async () => {
  workspaceResponse = () => json(personalDocument()); mount("/chart?setupId=41"); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); const item = engine.instances.at(-1)!; const savedCauses = item.options.savedCauses;
  fireEvent.click(screen.getByText("Away")); let finish!: (response: Response) => void; contextResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); workspaceResponse = () => json({}, 503);
  fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(calls.filter(({ path }) => path === "/v1/chart/setup-context/41")).toHaveLength(2)); expect(workspaceCalls()).toHaveLength(1);
  await act(async () => { finish(json(chartSetupContextFixture())); await Promise.resolve(); }); expect(await screen.findByRole("alert", { name: "Личные индикаторы" })).toHaveTextContent("последние успешно прочитанные");
  expect(item.indicators).toEqual(personalDocument().indicators); expect(item.indicatorRatio).toBe(0.41); expect(engine.instances).toHaveLength(1); expect(item.options.savedCauses).toBe(savedCauses);
  fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(workspaceCalls()).toHaveLength(3)); await personalReadSettled(); expect(item.indicatorRatio).toBe(0.41); expect(item.indicators).toEqual(personalDocument().indicators);
  workspaceResponse = () => json(personalDocument(35, 0.33)); fireEvent.click(screen.getByRole("button", { name: "Повторить личные индикаторы" })); await waitFor(() => expect(item.indicatorRatio).toBe(0.33));
  expect(item.indicators).toEqual(personalDocument(35, 0.33).indicators); expect(item.options.savedCauses).toBe(savedCauses); expect(engine.instances).toHaveLength(1); expect(item.disposed).toBe(false); expect(mutations()).toHaveLength(0); expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull();
});
it.each(["setup", "direct", "ordinary", "inactive", "unmount"])("aborts setup personal reads on %s and isolates late results from the next route", async (mode) => {
  let finish!: (response: Response) => void; workspaceResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); const rendered = mount("/chart?setupId=41");
  await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(workspaceCalls()).toHaveLength(1)); const signal = workspaceCalls()[0]!.init?.signal; workspaceResponse = () => json(personalDocument(35, 0.33));
  if (mode === "setup") fireEvent.click(screen.getByText("Saved42")); else if (mode === "direct") fireEvent.click(screen.getByText("Direct2")); else if (mode === "ordinary") fireEvent.click(screen.getByRole("link", { name: "Обычное рабочее место" })); else if (mode === "inactive") fireEvent.click(screen.getByText("Away")); else rendered.unmount();
  expect(signal?.aborted).toBe(true); if (mode !== "inactive" && mode !== "unmount") await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.33));
  await act(async () => { finish(json(personalDocument())); await Promise.resolve(); });
  if (mode === "inactive") { fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.33)); }
  if (mode !== "unmount") { expect(engine.instances.at(-1)!.indicators).toEqual(personalDocument(35, 0.33).indicators); expect(screen.queryByRole("alert", { name: "Личные индикаторы" })).toBeNull(); }
  expect(workspaceCalls()).toHaveLength(mode === "unmount" ? 1 : 2); expect(mutations()).toHaveLength(0);
});
it("does not inherit a successful setup snapshot in direct mode or a direct snapshot when Back restores setup", async () => {
  workspaceResponse = () => json(personalDocument()); mount("/chart?setupId=41"); await screen.findByRole("img", { name: /ETHUSDT/ }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41));
  let finish!: (response: Response) => void; workspaceResponse = () => new Promise<Response>((resolve) => { finish = resolve; }); fireEvent.click(screen.getByText("Direct2"));
  await waitFor(() => expect(engine.instances).toHaveLength(2)); expect(engine.instances.at(-1)!.indicators).toEqual([]); expect(engine.instances.at(-1)!.indicatorRatio).toBe(DEFAULT_RSI_PANEL_RATIO); expect(engine.instances.at(-1)!.options.savedCauses).toBeUndefined();
  await act(async () => { finish(json(personalDocument(35, 0.33))); await Promise.resolve(); }); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.33));
  workspaceResponse = () => json(personalDocument()); fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); expect(engine.instances.at(-1)!.indicators).toEqual(personalDocument().indicators); expect(engine.instances.at(-1)!.options.savedCauses).toBeUndefined(); expect(mutations()).toHaveLength(0);
});
it("setup StrictMode replay aborts stale endpoint reads and admits one current personal snapshot", async () => {
  render(<StrictMode><MemoryRouter initialEntries={["/chart?setupId=41"]}><Harness /></MemoryRouter></StrictMode>); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled();
  expect(calls.map(({ path }) => path)).toEqual(["/v1/chart/setup-context/41", "/v1/chart/setup-context/41", "/v1/chart/workspace"]); expect(calls[0]!.init?.signal?.aborted).toBe(true); expect(engine.instances.filter((item) => !item.disposed)).toHaveLength(1); expect(mutations()).toHaveLength(0);
});
it("opens saved entry identity/view without forced cause/position rendering, ignores conflicting query fields and never owns a workspace writer/live subscription", async () => {
  workspaceResponse = () => json(personalDocument());
  mount("/chart?setupId=41&instrumentId=1&tf=bad&from=no&to=0");
  await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  await waitFor(() => expect(engine.instances.at(-1)?.indicatorRatio).toBe(0.41)); expect(engine.instances).toHaveLength(1);
  expect(screen.queryByRole("button", { name: "Принять в рабочее место" })).toBeNull();
  const item = engine.instances.at(-1)!; const saved = chartSetupContextFixture();
  expect(saved.view.status).toBe("available"); if (saved.view.status !== "available") throw new Error("fixture");
  expect(item.options.initialView).toEqual({ from: saved.view.value.from + 300, to: saved.view.value.to + 300, priceRange: null });
  expect(item.instrumentId).toBe(2); expect(item.options.live).toBe(false); expect(item.options.exactInitialView).toBe(true); expect(item.indicators).toEqual(personalDocument().indicators);
  expect(item.options).not.toHaveProperty("savedPosition"); expect(item.options).not.toHaveProperty("savedCauses");
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.4); });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/chart/setup-context/41", "/v1/chart/workspace"]); expect(mutations()).toEqual([]);
  fireEvent.click(screen.getByText("Сохранённая рекомендация: сохранено"));
  expect(JSON.parse(screen.getByLabelText("Сохранённая рекомендация").textContent)).toEqual(saved.recommendation.status === "available" ? saved.recommendation.value : null);
  expect(document.querySelector("script")).toBeNull(); expect(screen.queryByLabelText("Статус сохранённых причин")).toBeNull(); expect(screen.queryByLabelText("Сохранённая позиция")).toBeNull();
  expect(screen.getByLabelText("Момент открытия графика")).toHaveTextContent("Вход по сохранённому исходу");
  fireEvent.click(screen.getByText("Сохранённые причины: сохранено"));
  expect(JSON.parse(screen.getByLabelText("Сохранённые причины").textContent)).toEqual(saved.causes.status === "available" ? saved.causes.value : null);
});
it("opens a setup target in the ordinary workspace and persists the selected instrument and centered view", async () => {
  const at = bucketAt(directView.from, "5m") + 15 * 300;
  const view = setupChartWindow(at, "5m");
  const target = { instrumentId: 2, timeframe: "5m" as const, ...view };
  let server = workspace;
  workspaceResponse = (init) => {
    if (init?.method !== "PATCH") return json(server);
    const { operation } = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation };
    server = { ...server, revision: server.revision + 1,
      selectedInstrumentId: operation.kind === "select" ? operation.instrumentId : server.selectedInstrumentId,
      views: operation.kind === "view" ? { ...server.views, [operation.instrumentId]: operation.view } : server.views };
    return json(server);
  };
  mount(setupChartPath(target.instrumentId, target.timeframe, view));
  await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  await waitFor(() => expect(mutations()).toHaveLength(2));
  const item = engine.instances.at(-1)!;
  expect(item.instrumentId).toBe(2); expect(item.timeframe).toBe("5m"); expect(item.options.initialView).toEqual({ ...view, priceRange: null });
  expect(item.options.exactInitialView).toBe(true); expect(item.options.live).toBe(true);
  expect(screen.getByLabelText("Current URL")).toHaveTextContent("/chart");
  expect(screen.getByLabelText("Таймфрейм")).toHaveValue("5m");
  expect(screen.getByRole("button", { name: "Индикаторы" })).toBeEnabled();
  expect(screen.queryByLabelText("Момент открытия графика")).toBeNull();
  const operations = mutations().map((call) => {
    const body = JSON.parse(call.init!.body as string) as { operation: ChartWorkspaceOperation };
    return body.operation;
  });
  expect(operations).toEqual([
    { kind: "view", instrumentId: 2, view: { timeframe: "5m", ...view, priceRange: null } },
    { kind: "select", instrumentId: 2 },
  ]);
  expect(server).toMatchObject({ revision: 9, selectedInstrumentId: 2, views: { 2: { timeframe: "5m", ...view, priceRange: null } } });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/chart/workspace", "/v1/instruments", "/v1/chart/workspace", "/v1/chart/workspace"]);
});
it("opens a WATCH signal without inventing an entry or requiring cause geometry", async () => {
  const saved = chartSetupContextFixture(); saved.outcome = { status: "unavailable", reason: "not_saved" }; saved.recommendation = { status: "unavailable", reason: "not_saved" }; saved.causes = { status: "unavailable", reason: "not_saved" };
  contextResponse = () => json(saved); mount("/chart?setupId=41"); await screen.findByRole("img", { name: /ETHUSDT/ }); await personalReadSettled();
  const navigation = setupChartNavigation(saved); if (navigation.status !== "available") throw new Error("fixture");
  expect(engine.instances.at(-1)!.options.initialView).toEqual({ from: navigation.view.from, to: navigation.view.to, priceRange: null });
  expect(screen.getByLabelText("Момент открытия графика")).toHaveTextContent("Время сигнала: вход не сохранён");
  expect(engine.instances.at(-1)!.options).not.toHaveProperty("savedPosition"); expect(engine.instances.at(-1)!.options).not.toHaveProperty("savedCauses"); expect(mutations()).toHaveLength(0);
});
it.each(["invalid-view", "missing-identity", "404", "invalid-query"])("does not silently fall back or read personal indicators for %s", async (kind) => {
  contextResponse = () => { const saved = chartSetupContextFixture(); if (kind === "invalid-view" && saved.view.status === "available") saved.view.value.from += 1; return kind === "404" ? json({}, 404) : json(kind === "missing-identity" ? { ...saved, instrument: null } : saved); };
  mount(kind === "invalid-query" ? "/chart?setupId=01&instrumentId=1" : "/chart?setupId=41");
  await screen.findByRole("alert"); expect(engine.instances).toHaveLength(0); expect(calls.every(({ path }) => path.startsWith("/v1/chart/setup-context/"))).toBe(true); expect(mutations()).toHaveLength(0);
  if (kind === "invalid-query") expect(calls).toHaveLength(0);
});
it("aborts a superseded context and ignores its late response", async () => {
  let finish!: (response: Response) => void;
  contextResponse = (id) => id === 41 ? new Promise<Response>((resolve) => { finish = resolve; }) : json({ ...chartSetupContextFixture(id), instrument: { ...chartSetupContextFixture(id).instrument, symbol: "SAVED42" } });
  mount("/chart?setupId=41"); await waitFor(() => expect(calls).toHaveLength(1)); const signal = calls[0]!.init?.signal;
  fireEvent.click(screen.getByText("Saved42")); await screen.findByRole("img", { name: /SAVED42/ }); expect(signal?.aborted).toBe(true);
  await act(async () => { finish(json(chartSetupContextFixture())); await Promise.resolve(); });
  expect(screen.queryByRole("img", { name: /ETHUSDT/ })).toBeNull(); expect(mutations()).toHaveLength(0);
});
it("restores ordinary workspace and frozen context with Back/Forward without a contextual PATCH", async () => {
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT, bybit, 1m/ }); const ordinary = engine.instances.at(-1)!;
  expect(ordinary.options.live).toBe(true); expect(ordinary.options.initialView?.priceRange).toEqual({ min: 80, max: 150 });
  fireEvent.click(screen.getByText("Saved41")); await screen.findByRole("img", { name: /ETHUSDT/ }); expect(ordinary.disposed).toBe(true);
  fireEvent.click(screen.getByText("Back")); await screen.findByRole("img", { name: /BTCUSDT/ }); expect(engine.instances.at(-1)!.options.initialView).toEqual(ordinary.options.initialView);
  fireEvent.click(screen.getByText("Forward")); await screen.findByRole("img", { name: /ETHUSDT/ }); expect(mutations()).toHaveLength(0); expect(workspace.pins).toEqual([{ instrumentId: 1, color: "#123456" }]);
});
it("aborts context loading on route inactivity and does not accidentally mount ordinary workspace", async () => {
  contextResponse = () => new Promise<Response>(() => { /* Held until abort. */ }); mount("/chart?setupId=41");
  await waitFor(() => expect(calls).toHaveLength(1)); fireEvent.click(screen.getByText("Away")); expect(calls[0]!.init?.signal?.aborted).toBe(true);
  expect(calls).toHaveLength(1); expect(engine.instances).toHaveLength(0);
});
