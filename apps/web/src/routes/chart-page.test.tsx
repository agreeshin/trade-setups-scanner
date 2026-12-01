import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { StrictMode } from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { Link, MemoryRouter, useLocation, useNavigate } from "react-router";
import { ChartPage } from "./chart-page";
import { RouteActiveContext } from "./route-active";
import { chartSetupContextFixture } from "../../test/chart-setup-context-fixture";
import type { ChartAdapterOptions, ChartStatus } from "../lib/chart-adapter";
import type { ChartIndicator } from "../lib/chart-indicators";
import type { ChartWorkspace } from "../lib/chart-workspace";

const engine = vi.hoisted(() => ({ instances: [] as { instrumentId: number; timeframe: string; options: ChartAdapterOptions; disposed: boolean; active: boolean; indicators: readonly ChartIndicator[] }[] }));
vi.mock("../lib/chart-adapter", () => ({ ChartAdapter: class {
  private readonly item: typeof engine.instances[number];
  constructor(_host: HTMLElement, _tooltip: HTMLElement, instrumentId: number, timeframe: string, report: (status: ChartStatus) => void, options: ChartAdapterOptions) {
    this.item = { instrumentId, timeframe, options, disposed: false, active: false, indicators: [] }; engine.instances.push(this.item); report({ kind: "ready", count: 1 });
  }
  setActive(active: boolean) { this.item.active = active; if (active && this.item.options.initialView) this.item.options.onViewChange?.(this.item.options.initialView); }
  setIndicators(indicators: readonly ChartIndicator[]) { this.item.indicators = indicators; }
  setIndicatorRatio() { /* No geometry in route ownership tests. */ }
  dispose() { this.item.disposed = true; }
} }));
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const workspace: ChartWorkspace = { revision: 7, selectedInstrumentId: 1, pins: [{ instrumentId: 1, color: "#123456" }], indicators: [], rsiPanelRatio: 0.3,
  views: { 1: { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 80, max: 150 } } } };
const directView = { from: 1_796_022_000, to: 1_796_028_000, priceRange: null };
const directSearch = (patch: Record<string, string> = {}) => `?${new URLSearchParams({ instrumentId: "2", tf: "5m", from: String(directView.from), to: String(directView.to), ...patch })}`;
const catalog = [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }, { id: 2, exchange: "other", category: "linear", symbol: "ETHUSDT", status: "Trading" }];
const calls: { path: string; init?: RequestInit }[] = [];
let contextResponse: (id: number) => Response | Promise<Response>;
let catalogResponse: () => Response | Promise<Response>;
beforeEach(() => {
  engine.instances.length = 0; calls.length = 0; contextResponse = (id) => json(chartSetupContextFixture(id)); catalogResponse = () => json({ instruments: catalog });
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    calls.push({ path, ...(init ? { init } : {}) });
    if (path.startsWith("/v1/chart/setup-context/")) return Promise.resolve(contextResponse(Number(path.split("/").at(-1))));
    if (path === "/v1/chart/workspace") return Promise.resolve(json(workspace));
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

it("direct chart opens only the exact authorized identity/window without workspace, indicators or live", async () => {
  mount(`/chart${directSearch()}&extra=ignored`); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  const item = engine.instances.at(-1)!;
  expect(item.instrumentId).toBe(2); expect(item.timeframe).toBe("5m"); expect(item.options.initialView).toEqual(directView);
  expect(item.options.live).toBe(false); expect(item.options.exactInitialView).toBe(true); expect(item.indicators).toEqual([]); expect(item.options.savedPosition).toBeUndefined(); expect(item.options.savedCauses).toBeUndefined();
  expect(screen.getByLabelText("Окно прямой ссылки")).toHaveTextContent(`UTC seconds [${directView.from}, ${directView.to})`);
  expect(screen.queryByRole("button", { name: "Индикаторы" })).toBeNull(); expect(screen.queryByLabelText("Закреплённые инструменты")).toBeNull();
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.4); });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments"]); expect(mutations()).toEqual([]);
  expect(calls[0]!.init?.credentials).toBe("same-origin"); expect(new Headers(calls[0]!.init?.headers).get("x-platform-request")).toBe("1");
});
it.each([
  "?instrumentId=2", "?tf=5m", "?from=0&to=600", `${directSearch()}&tf=5m`, `${directSearch()}&instrumentId=2`,
  directSearch({ from: String(directView.from + 1) }), directSearch({ to: String(directView.from + 1001 * 300) }),
  directSearch({ tf: "1w", from: "345600", to: String(345600 + 262 * 604800) }),
])("direct chart rejects invalid query %s before reading any catalog/workspace", async (search) => {
  mount(`/chart${search}`); await screen.findByRole("alert"); expect(engine.instances).toHaveLength(0); expect(calls).toHaveLength(0);
});
it.each([
  null, {}, [], { instruments: null }, { instruments: "not-an-array" }, { instruments: [null] },
  { instruments: [{ ...catalog[1], id: "2" }] }, { instruments: [{ ...catalog[1], symbol: "" }] },
  { instruments: [{ ...catalog[1], exchange: null }] }, { instruments: [{ ...catalog[1], category: {} }] },
  { instruments: [catalog[1], catalog[1]] }, { instruments: [catalog[1], { ...catalog[0], id: 0 }] },
])("direct chart fails closed on corrupt or duplicate catalog entries %j", async (data) => {
  catalogResponse = () => json(data); mount(`/chart${directSearch()}`);
  expect(await screen.findByRole("alert")).toHaveTextContent("Некорректный каталог"); expect(engine.instances).toHaveLength(0);
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments"]); expect(mutations()).toHaveLength(0);
});
it.each(["missing", "unavailable"])("direct chart explains %s catalog identity and retries without fallback", async (kind) => {
  catalogResponse = () => kind === "missing" ? json({ instruments: [catalog[0]] }) : json({}, 503);
  mount(`/chart${directSearch()}`); expect(await screen.findByRole("alert")).toHaveTextContent(kind === "missing" ? "ID 2 отсутствует" : "HTTP 503");
  expect(engine.instances).toHaveLength(0); catalogResponse = () => json({ instruments: catalog });
  fireEvent.click(screen.getByRole("button", { name: "Повторить каталог" })); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments"]); expect(engine.instances.at(-1)!.options.initialView).toEqual(directView);
});
it.each(["DirectFrom", "DirectTo"])("direct chart remounts on %s and restores each exact range with Back/Forward", async (link) => {
  mount(`/chart${directSearch()}`); await screen.findByRole("img", { name: /ETHUSDT/ }); const original = engine.instances.at(-1)!;
  const changed = { ...directView, ...(link === "DirectFrom" ? { from: directView.from + 300 } : { to: directView.to + 300 }) };
  fireEvent.click(screen.getByText(link)); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(changed));
  expect(original.disposed).toBe(true); expect(engine.instances).toHaveLength(2);
  fireEvent.click(screen.getByText("Back")); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(directView));
  fireEvent.click(screen.getByText("Forward")); await waitFor(() => expect(engine.instances.at(-1)!.options.initialView).toEqual(changed));
  expect(engine.instances).toHaveLength(4); expect(calls.every(({ path }) => path === "/v1/instruments")).toBe(true); expect(mutations()).toHaveLength(0);
});
it("direct chart restores ordinary workspace through Back/Forward without contextual writes", async () => {
  mount("/chart"); await screen.findByRole("img", { name: /BTCUSDT, bybit, 1m/ }); const ordinary = engine.instances.at(-1)!;
  fireEvent.click(screen.getByText("Direct2")); await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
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
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments"]);
});
it("direct chart StrictMode effect replay aborts the first catalog read and admits only the current identity", async () => {
  render(<StrictMode><MemoryRouter initialEntries={[`/chart${directSearch()}`]}><Harness /></MemoryRouter></StrictMode>);
  await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/instruments", "/v1/instruments"]);
  expect(calls[0]!.init?.signal?.aborted).toBe(true); expect(calls[1]!.init?.signal?.aborted).toBe(false);
  expect(engine.instances.filter((item) => !item.disposed)).toHaveLength(1); expect(engine.instances.every((item) => item.instrumentId === 2)).toBe(true);
});
it("direct chart aborts catalog loading on route inactivity without opening workspace", async () => {
  catalogResponse = () => new Promise<Response>(() => { /* Held until abort. */ }); mount(`/chart${directSearch()}`);
  await waitFor(() => expect(calls).toHaveLength(1)); fireEvent.click(screen.getByText("Away")); expect(calls[0]!.init?.signal?.aborted).toBe(true);
  expect(calls).toHaveLength(1); expect(engine.instances).toHaveLength(0);
});

it("opens frozen identity/view, ignores conflicting query fields and never owns a workspace writer/live subscription", async () => {
  mount("/chart?setupId=41&instrumentId=1&tf=bad&from=no&to=0");
  await screen.findByRole("img", { name: /ETHUSDT, other, 5m/ });
  await waitFor(() => expect(engine.instances).toHaveLength(1));
  const item = engine.instances.at(-1)!; const saved = chartSetupContextFixture();
  expect(saved.view.status).toBe("available"); if (saved.view.status !== "available") throw new Error("fixture");
  expect(item.options.initialView).toEqual({ from: saved.view.value.from, to: saved.view.value.to, priceRange: null });
  expect(item.instrumentId).toBe(2); expect(item.options.live).toBe(false); expect(item.indicators).toEqual([]); expect(item.options.savedPosition).toMatchObject({ direction: "short", status: "tp", entryPrice: 100, closePrice: 86 });
  expect(item.options.savedCauses?.[0]).toMatchObject({ id: "pivot-1", end: null }); expect(typeof item.options.savedCauses?.[0]?.anchorAt).toBe("number"); expect(typeof item.options.savedCauses?.[0]?.availableAt).toBe("number");
  act(() => { item.options.onViewChange?.({ from: 300, to: 600, priceRange: null }); item.options.onIndicatorRatioChange?.(0.4); });
  expect(calls.map(({ path }) => path)).toEqual(["/v1/chart/setup-context/41"]); expect(mutations()).toEqual([]);
  fireEvent.click(screen.getByText("Сохранённая рекомендация: сохранено"));
  expect(JSON.parse(screen.getByLabelText("Сохранённая рекомендация").textContent)).toEqual(saved.recommendation.status === "available" ? saved.recommendation.value : null);
  expect(document.querySelector("script")).toBeNull(); expect(screen.getByLabelText("Статус сохранённых причин")).toHaveTextContent("Сохранённые причины: 1");
  expect(screen.getByLabelText("Сохранённая позиция")).toHaveTextContent("закрыта по TP");
});
it.each(["unavailable", "missing-identity", "404", "invalid-query"])("does not silently fall back for %s", async (kind) => {
  contextResponse = () => { const saved = chartSetupContextFixture(); if (kind === "unavailable") saved.view = { status: "unavailable", reason: "not_saved" }; return kind === "404" ? json({}, 404) : json(kind === "missing-identity" ? { ...saved, instrument: null } : saved); };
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
