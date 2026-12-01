import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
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
const calls: { path: string; init?: RequestInit }[] = [];
let contextResponse: (id: number) => Response | Promise<Response>;
beforeEach(() => {
  engine.instances.length = 0; calls.length = 0; contextResponse = (id) => json(chartSetupContextFixture(id));
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    calls.push({ path, ...(init ? { init } : {}) });
    if (path.startsWith("/v1/chart/setup-context/")) return Promise.resolve(contextResponse(Number(path.split("/").at(-1))));
    if (path === "/v1/chart/workspace") return Promise.resolve(json(workspace));
    if (path === "/v1/instruments") return Promise.resolve(json({ instruments: [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }] }));
    return Promise.resolve(json({}));
  }));
});
afterEach(() => { cleanup(); expect(engine.instances.every((item) => item.disposed)).toBe(true); vi.unstubAllGlobals(); });
function Harness() {
  const location = useLocation(); const navigate = useNavigate(); const active = location.pathname === "/chart";
  return <><Link to="/chart?setupId=41&instrumentId=1&tf=bad&from=no&to=0">Saved41</Link><Link to="/chart?setupId=42">Saved42</Link><Link to="/other">Away</Link>
    <button onClick={() => { void navigate(-1); }}>Back</button><button onClick={() => { void navigate(1); }}>Forward</button>
    <output aria-label="Current URL">{location.pathname}{location.search}</output><RouteActiveContext.Provider value={active}><div hidden={!active}><ChartPage /></div></RouteActiveContext.Provider></>;
}
const mount = (url: string) => render(<MemoryRouter initialEntries={[url]}><Harness /></MemoryRouter>);
const mutations = () => calls.filter(({ init }) => init?.method === "PATCH");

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
