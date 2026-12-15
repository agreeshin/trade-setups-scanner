import { afterEach, describe, expect, it, vi } from "vitest";
import { waitFor } from "@testing-library/react";
import { ChartWorkspaceClient, DEFAULT_RSI_PANEL_RATIO, MAX_WORKSPACE_RESPONSE_BYTES, acceptChartWorkspaceView, defaultDrawingStyle, getChartWorkspace, patchChartWorkspace, parseChartWorkspace, type ChartAcceptedView, type ChartWorkspace, type ChartWorkspaceOperation } from "./chart-workspace";
import { computationKey, createChartIndicator, parseIndicatorCatalog, type ChartIndicator } from "./chart-indicators";
import { chartIndicatorCatalogFixture } from "../../test/chart-indicator-fixture";

const fresh = (): ChartWorkspace => ({ revision: 0, selectedInstrumentId: 1, pins: [], views: {}, indicators: [], rsiPanelRatio: DEFAULT_RSI_PANEL_RATIO, zoomTimeframe: "1m", drawingsByInstrument: {}, drawingDefaults: {} });
const rsi = (length = 14, instanceId = "rsi:one"): ChartIndicator => ({ computation: { instanceId, definitionId: "rsi-wilder", version: 1, params: { length } }, visible: true, presentation: { color: "#aBc", width: 2, lineStyle: "dashed", overbought: 70.5, oversold: 29.25 } });
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
let client: ChartWorkspaceClient | undefined;
afterEach(() => { client?.stop(); client = undefined; vi.unstubAllGlobals(); });

describe("zoom and per-instrument drawings", () => {
  it("roundtrips legacy and independent directional settings without injecting hidden flags", () => {
    const catalog = parseIndicatorCatalog(chartIndicatorCatalogFixture);
    const indicators = ["triangles_bullish", "triangles_bearish", "triangles"].map(id => createChartIndicator(catalog.definitions.find(d => d.id === id)!, id));
    indicators[1]!.visible = false;
    indicators[1]!.presentation.triangleStyle!.textSize = 14;
    Object.assign(indicators[0]!.computation.params, { timeframes: ["1M", "2m"], bullishDescending: false });
    const workspace = { ...fresh(), indicators };
    expect(parseChartWorkspace(JSON.parse(JSON.stringify(workspace)))).toEqual(workspace);
    for (const i of [0, 1]) {
      for (const patch of [{ bullish: true }, { bearish: false }, { [i ? "bullishDescending" : "bearishAscending"]: false }, { requirePoleCorrection: undefined }]) {
        const bad = structuredClone(workspace);
        Object.assign(bad.indicators[i]!.computation.params, patch);
        expect(() => parseChartWorkspace(JSON.parse(JSON.stringify(bad)))).toThrow();
      }
    }
  });
  const line = () => ({ ...defaultDrawingStyle("horizontal"), id: "line-1", kind: "horizontal" as const, color: "#11aAbB", points: [{ time: 123, price: 1.25 }] });
  it("keeps the last global style per kind across pairs and deletion of unsent figures", async () => {
    let finish!: (response: Response) => void;
    let server = fresh();
    const writes: ChartWorkspaceOperation[] = [];
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (!init?.body) return Promise.resolve(json(server));
      const { operation } = JSON.parse(init.body as string) as { operation: ChartWorkspaceOperation };
      writes.push(operation);
      if (operation.kind !== "drawings") return new Promise<Response>(resolve => { finish = resolve; });
      server = { ...server, revision: server.revision + 1, drawingDefaults: { ...server.drawingDefaults, ...operation.defaults } };
      return Promise.resolve(json(server));
    }));
    client = new ChartWorkspaceClient(); client.start();
    await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "zoomTimeframe", zoomTimeframe: "5m" });
    const trend = defaultDrawingStyle("trend"); const horizontal = defaultDrawingStyle("horizontal");
    client.update({ kind: "drawings", instrumentId: 1, drawings: [line()], defaults: { horizontal, trend } });
    const latest = { ...horizontal, width: 4 };
    client.update({ kind: "drawings", instrumentId: 2, drawings: [], defaults: { horizontal: latest } });
    client.update({ kind: "drawings", instrumentId: 1, drawings: [] });
    latest.width = 3;
    const expected = { trend, horizontal: { ...horizontal, width: 4 } };
    expect(client.snapshot().workspace?.drawingDefaults).toEqual(expected);
    server = { ...server, revision: 1, zoomTimeframe: "5m" }; finish(json(server));
    await waitFor(() => expect(client!.snapshot().saving).toBe(false));
    expect(server.drawingDefaults).toEqual(expected); expect(writes).toHaveLength(3);
    expect(client.snapshot().workspace?.drawingsByInstrument).toEqual({});
  });
  it("loads both legacy triangle formats and keys each filter change independently", () => {
    const definition = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find(d => d.id === "triangles")!;
    const tri = createChartIndicator(definition, "tri:one");
    if (tri.computation.definitionId !== "triangles") throw new Error("fixture");
    const legacy: Record<string, unknown> = { ...tri.computation.params };
    const before = computationKey(tri.computation);
    const read = (params: unknown) => parseChartWorkspace({ ...fresh(), indicators: [{ ...tri, computation: { ...tri.computation, params } }] });
    for (const [key, value] of Object.entries({ requirePoleCorrection: true, maxPoleCorrectionPct: 50.5, requireCounterCandle: true, maxCounterCandlePct: 40.5 })) {
      delete legacy[key];
      expect(computationKey({ ...tri.computation, params: { ...tri.computation.params, [key]: value } })).not.toBe(before);
    }
    expect(read({ ...legacy, requireOscillations: true, minTransitions: 6 }).indicators[0]!.computation.params).toEqual({ ...tri.computation.params, requireOscillations: true, minTransitions: 6 });
    for (const key of ["maxPoleCorrectionPct", "maxCounterCandlePct"]) {
      for (const value of [0, 40.25, 100]) expect(read({ ...legacy, [key]: value }).indicators[0]!.computation.params).toHaveProperty(key, value);
      for (const value of [-0.1, 100.1, NaN, "40"]) expect(() => read({ ...legacy, [key]: value })).toThrow();
    }
    for (const key of ["requirePoleCorrection", "requireCounterCandle"]) expect(() => read({ ...legacy, [key]: 1 })).toThrow();
    for (const [key, value] of Object.entries({ requireOscillations: true, minUpperThirdPct: 21, minLowerThirdPct: 18, minTransitions: 4 })) {
      delete legacy[key];
      expect(computationKey({ ...tri.computation, params: { ...tri.computation.params, [key]: value } })).not.toBe(before);
    }
    expect(read(legacy).indicators).toEqual([tri]);
    expect(legacy).not.toHaveProperty("requireOscillations");
    expect(() => read({ ...legacy, minTransitions: 1.5 })).toThrow();
    expect(() => read({ ...legacy, minLowerThirdPct: 81 })).toThrow();
  });
  it("reloads ordered triangle settings alongside drawings and independent tool defaults", async () => {
    const definition = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find(d => d.id === "triangles")!;
    const tri = createChartIndicator(definition, "tri:one");
    if (tri.computation.definitionId !== "triangles") throw new Error("fixture");
    tri.computation.params = { ...tri.computation.params, timeframes: ["1M", "2m", "1m", "1w"], minPoleRatio: 1.375, touchAtr: 0.225,
      requireOscillations: true, minUpperThirdPct: 19.5, minLowerThirdPct: 25, minTransitions: 4,
      requirePoleCorrection: true, maxPoleCorrectionPct: 61.5, requireCounterCandle: true, maxCounterCandlePct: 45.25 };
    Object.assign(tri.presentation.triangleStyle!, { bearishWidth: 5, showPole: false, bullishTextColor: "#64748b" });
    expect(Object.keys(tri.presentation.triangleStyle!)).toHaveLength(18);
    const horizontal = { ...defaultDrawingStyle("horizontal"), width: 3 };
    const trend = { ...defaultDrawingStyle("trend"), width: 4 };
    const server = fresh();
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.body) {
        if (typeof init.body !== "string") throw new Error("Expected JSON body");
        const { revision, operation: op } = JSON.parse(init.body) as { revision: number; operation: ChartWorkspaceOperation };
        expect(revision).toBe(server.revision);
        if (op.kind === "indicators") server.indicators = op.indicators;
        else if (op.kind === "drawings") {
          server.drawingsByInstrument = { ...server.drawingsByInstrument, [op.instrumentId]: op.drawings };
          server.drawingDefaults = { ...server.drawingDefaults, ...op.defaults };
        } else throw new Error("unexpected address");
        server.revision++;
      }
      return Promise.resolve(json(server));
    }));
    client = new ChartWorkspaceClient(); client.start();
    await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "drawings", instrumentId: 1, drawings: [line()], defaults: { horizontal } });
    client.update({ kind: "indicators", indicators: [tri] });
    client.update({ kind: "drawings", instrumentId: 2, drawings: [line()], defaults: { trend } });
    await waitFor(() => expect(client!.snapshot().workspace?.revision).toBe(3));
    expect(await getChartWorkspace(new AbortController().signal)).toEqual({ ...fresh(), revision: 3,
      indicators: [tri], drawingsByInstrument: { 1: [line()], 2: [line()] }, drawingDefaults: { horizontal, trend } });
  });
  it("rejects malformed or oversized figures before saving", () => {
    const style = defaultDrawingStyle("longPosition");
    for (const drawingDefaults of [null, { rectangle: style }, { trend: { ...style, width: 6 } }, { horizontal: line() }]) {
      expect(() => parseChartWorkspace({ ...fresh(), drawingDefaults })).toThrow();
    }
    const position = { ...line(), kind: "longPosition", points: [{ time: 1, price: 2 }, { time: 2, price: 3 }, { time: 1, price: 1 }] };
    expect(parseChartWorkspace({ ...fresh(), drawingsByInstrument: { 1: [position] } }).drawingsByInstrument).toEqual({ 1: [position] });
    expect(() => parseChartWorkspace({ ...fresh(), drawingsByInstrument: { 1: [{ ...position, kind: "shortPosition" }] } })).toThrow();
    for (const bad of [{ color: "#abc" }, { kind: "ray" }, { points: [{ time: 1.5, price: 1 }] },
      { points: [{ time: 1, price: NaN }] }, { id: "" }, { extra: true }]) {
      expect(() => parseChartWorkspace({ ...fresh(), drawingsByInstrument: { 1: [{ ...line(), ...bad }] } })).toThrow();
    }
    for (const drawingsByInstrument of [{ "01": [line()] }, { 1: [line(), line()] },
      { 1: Array.from({ length: 101 }, (_, i) => ({ ...line(), id: String(i) })) }]) {
      expect(() => parseChartWorkspace({ ...fresh(), drawingsByInstrument })).toThrow();
    }
    expect(() => parseChartWorkspace({ ...fresh(), zoomTimeframe: "3m" })).toThrow();
  });
  it("snapshots edits, keeps separate instrument addresses and discards stale changes after 409", async () => {
    let finish!: (response: Response) => void;
    const remote = { ...fresh(), revision: 3, zoomTimeframe: "1h", drawingsByInstrument: { 1: [{ ...line(), id: "remote" }] } };
    const fetch = vi.fn().mockResolvedValueOnce(json(fresh())).mockReturnValueOnce(new Promise<Response>(resolve => { finish = resolve; }))
      .mockResolvedValueOnce(json({}, 409)).mockResolvedValueOnce(json(remote));
    vi.stubGlobal("fetch", fetch);
    client = new ChartWorkspaceClient(); client.start();
    await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "zoomTimeframe", zoomTimeframe: "5m" });
    const drawing = line();
    client.update({ kind: "drawings", instrumentId: 1, drawings: [drawing], defaults: { horizontal: defaultDrawingStyle("horizontal") } });
    drawing.points[0]!.price = 8;
    client.update({ kind: "drawings", instrumentId: 2, drawings: [drawing] });
    expect(client.snapshot().workspace?.drawingsByInstrument).toEqual({ 1: [line()], 2: [drawing] });
    client.update({ kind: "drawings", instrumentId: 2, drawings: [] });
    expect(client.snapshot().workspace?.drawingsByInstrument).toEqual({ 1: [line()] });
    finish(json({ ...fresh(), revision: 1, zoomTimeframe: "5m" }));
    await waitFor(() => expect(client!.snapshot().workspace).toEqual(remote));
    expect(fetch).toHaveBeenCalledTimes(4);
    expect(client.snapshot().notice).toContain("другой вкладке");
  });
});

describe("explicit one-shot direct view acceptance", () => {
  const view = (): ChartAcceptedView => ({ timeframe: "5m", from: 120_000, to: 120_600, priceRange: null });
  const saved = (): ChartWorkspace => ({ ...fresh(), revision: 7, pins: [{ instrumentId: 1, color: "#abc" }], indicators: [rsi()], rsiPanelRatio: 0.35,
    views: { 1: { timeframe: "1m", from: 60_000, to: 60_600, priceRange: { min: 3, max: 7 } }, 3: { timeframe: "1h", from: null, to: null, priceRange: null } } });
  it("does no passive I/O, then sends one authenticated GET/PATCH with the fetched revision and preserves the authoritative document", async () => {
    const before = saved(); const accepted: ChartWorkspace = { ...before, revision: 8, selectedInstrumentId: 2, views: { ...before.views, 2: view() } };
    const fetch = vi.fn((_url: string, init?: RequestInit) => Promise.resolve(json(init?.method === "PATCH" ? accepted : before))); vi.stubGlobal("fetch", fetch);
    expect(fetch).not.toHaveBeenCalled(); const controller = new AbortController();
    expect(await acceptChartWorkspaceView(2, view(), controller.signal)).toEqual(accepted);
    expect(fetch).toHaveBeenCalledTimes(2);
    for (const [url, init] of fetch.mock.calls) { expect(url).toBe("/v1/chart/workspace"); expect(init?.credentials).toBe("same-origin"); expect(init?.signal).toBe(controller.signal); expect(new Headers(init?.headers).get("x-platform-request")).toBe("1"); }
    expect(fetch.mock.calls[0]![1]?.method).toBeUndefined();
    const patch = fetch.mock.calls[1]![1]!; expect(patch.method).toBe("PATCH"); expect(new Headers(patch.headers).get("Content-Type")).toBe("application/json");
    expect(JSON.parse(patch.body as string)).toEqual({ revision: 7, operation: { kind: "acceptView", instrumentId: 2, view: view() } });
    expect(before.selectedInstrumentId).toBe(1); expect(before.views[2]).toBeUndefined(); expect(accepted.pins).toEqual(before.pins); expect(accepted.indicators).toEqual(before.indicators); expect(accepted.rsiPanelRatio).toBe(0.35); expect(accepted.views[1]).toEqual(before.views[1]); expect(accepted.views[3]).toEqual(before.views[3]);
  });
  it("never replays a 409 and starts a fresh GET/revision only on the next explicit invocation", async () => {
    let revision = 7; let fail = true;
    const fetch = vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method !== "PATCH") return Promise.resolve(json({ ...saved(), revision }));
      if (fail) return Promise.resolve(json({ error: "chart_workspace_conflict" }, 409));
      return Promise.resolve(json({ ...saved(), revision: revision + 1, selectedInstrumentId: 2, views: { ...saved().views, 2: view() } }));
    }); vi.stubGlobal("fetch", fetch);
    await expect(acceptChartWorkspaceView(2, view(), new AbortController().signal)).rejects.toThrow("409"); await Promise.resolve(); expect(fetch).toHaveBeenCalledTimes(2);
    revision = 22; fail = false; expect((await acceptChartWorkspaceView(2, view(), new AbortController().signal)).revision).toBe(23);
    expect(fetch.mock.calls.map(([, init]) => init?.method ?? "GET")).toEqual(["GET", "PATCH", "GET", "PATCH"]);
    expect(fetch.mock.calls.filter(([, init]) => init?.method === "PATCH").map(([, init]) => (JSON.parse(init!.body as string) as { revision: number }).revision)).toEqual([7, 22]);
  });
  it.each(["read", "write"])("does not automatically retry a failed %s", async (phase) => {
    const fetch = vi.fn((_url: string, init?: RequestInit) => Promise.resolve(phase === "read" || init?.method === "PATCH" ? json({}, 503) : json(saved()))); vi.stubGlobal("fetch", fetch);
    await expect(acceptChartWorkspaceView(2, view(), new AbortController().signal)).rejects.toThrow("503"); await Promise.resolve(); expect(fetch).toHaveBeenCalledTimes(phase === "read" ? 1 : 2);
  });
  it.each(["read", "write"])("bounds and cancels an oversized %s response before parsing", async (phase) => {
    const cancel = vi.fn(); const oversized = () => new Response(new ReadableStream({ start(controller) { controller.enqueue(new Uint8Array(MAX_WORKSPACE_RESPONSE_BYTES + 1)); }, cancel }));
    const fetch = vi.fn((_url: string, init?: RequestInit) => Promise.resolve(phase === "read" || init?.method === "PATCH" ? oversized() : json(saved()))); vi.stubGlobal("fetch", fetch);
    await expect(acceptChartWorkspaceView(2, view(), new AbortController().signal)).rejects.toThrow("лимит размера"); expect(cancel).toHaveBeenCalledOnce(); expect(fetch).toHaveBeenCalledTimes(phase === "read" ? 1 : 2);
  });
  it.each(["read", "write"])("rejects a malformed %s document without success or replay", async (phase) => {
    const fetch = vi.fn((_url: string, init?: RequestInit) => Promise.resolve(json(phase === "read" || init?.method === "PATCH" ? { ...saved(), indicators: [rsi(0)] } : saved()))); vi.stubGlobal("fetch", fetch);
    await expect(acceptChartWorkspaceView(2, view(), new AbortController().signal)).rejects.toThrow("invalid_chart_workspace_indicators"); expect(fetch).toHaveBeenCalledTimes(phase === "read" ? 1 : 2);
  });
  it("snapshots the exact operation before awaiting GET, then rejects an abort before PATCH", async () => {
    let finish!: (response: Response) => void; const requested = view(); const controller = new AbortController();
    const fetch = vi.fn((_url: string, init?: RequestInit) => init?.method === "PATCH" ? Promise.resolve(json(saved())) : new Promise<Response>((resolve) => { finish = resolve; })); vi.stubGlobal("fetch", fetch);
    const pending = acceptChartWorkspaceView(2, requested, controller.signal); requested.from = 120_300;
    finish(json(saved())); await pending;
    expect((JSON.parse(fetch.mock.calls[1]![1]!.body as string) as { operation: { view: ChartAcceptedView } }).operation.view).toEqual(view());
    const cancelled = acceptChartWorkspaceView(2, view(), controller.signal); controller.abort(); finish(json(saved())); await expect(cancelled).rejects.toMatchObject({ name: "AbortError" }); expect(fetch).toHaveBeenCalledTimes(3);
  });
  it("cancels a held response reader on abort and releases its lock without PATCH", async () => {
    const cancel = vi.fn(); const response = new Response(new ReadableStream({ start(controller) { controller.enqueue(new TextEncoder().encode("{")); }, cancel }));
    const fetch = vi.fn(() => Promise.resolve(response)); vi.stubGlobal("fetch", fetch); const controller = new AbortController(); const pending = acceptChartWorkspaceView(2, view(), controller.signal);
    await waitFor(() => expect(response.body?.locked).toBe(true)); controller.abort(); await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    expect(cancel).toHaveBeenCalledOnce(); expect(response.body?.locked).toBe(false); expect(fetch).toHaveBeenCalledOnce();
  });
  it("rejects already-aborted or invalid acceptance before any request", async () => {
    const fetch = vi.fn(); vi.stubGlobal("fetch", fetch); const controller = new AbortController(); controller.abort();
    await expect(acceptChartWorkspaceView(2, view(), controller.signal)).rejects.toMatchObject({ name: "AbortError" });
    for (const patch of [{ instrumentId: 0 }, { instrumentId: 2147483648 }, { view: { ...view(), from: null } }, { view: { ...view(), from: 120_001 } }, { view: { ...view(), to: 120_000 + 1001 * 300 } }, { view: { ...view(), priceRange: { min: 1, max: 2 } } }, { view: { ...view(), extra: true } }]) {
      const operation = { kind: "acceptView", instrumentId: 2, view: view(), ...patch } as ChartWorkspaceOperation;
      await expect(patchChartWorkspace(7, operation, new AbortController().signal)).rejects.toThrow("invalid_chart_accept_view");
    }
    expect(fetch).not.toHaveBeenCalled();
  });
  it("applies selection and view atomically in the addressed client while preserving unrelated state", async () => {
    const before = saved(); const accepted = { ...before, revision: 8, selectedInstrumentId: 2, views: { ...before.views, 2: view() } }; let finish!: (response: Response) => void;
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => init?.method === "PATCH" ? new Promise<Response>((resolve) => { finish = resolve; }) : Promise.resolve(json(before))));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready")); client.update({ kind: "acceptView", instrumentId: 2, view: view() });
    expect(client.snapshot().workspace).toEqual({ ...accepted, revision: 7 }); finish(json(accepted)); await waitFor(() => expect(client!.snapshot().saving).toBe(false)); expect(client.snapshot().workspace).toEqual(accepted);
  });
  it("does not optimistically select an instrument when accepting a new view would exceed the limit", async () => {
    const before = { ...saved(), views: Object.fromEntries(Array.from({ length: 500 }, (_, index) => [index + 1, view()])) };
    const fetch = vi.fn(() => Promise.resolve(json(before))); vi.stubGlobal("fetch", fetch); client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "acceptView", instrumentId: 501, view: view() }); expect(client.snapshot().saveError).toContain("500"); expect(client.snapshot().workspace).toEqual(before); expect(fetch).toHaveBeenCalledOnce();
  });
});

describe("chart workspace addressed revision writer", () => {
  it("round-trips imbalance multi-TF settings and all independent per-side/state styles through GET/PATCH/reload", async () => {
    const definition = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === "imbalance")!;
    const indicator = createChartIndicator(definition, "imbalance-1");
    if (indicator.computation.definitionId !== "imbalance") throw new Error("fixture");
    indicator.computation.params = { timeframes: ["15m", "2h", "1w"], minWidthPercent: 0.125 }; indicator.visible = false;
    indicator.presentation.imbalanceStyles!.bearishOpen = { borderColor: "#123", fillColor: "#abcdef", borderOpacity: 83, fillOpacity: 0, lineStyle: "solid", widths: { "15m": 5, "30m": 4, "1h": 3, "2h": 2, "4h": 1, "1d": 4, "1w": 5 } };
    indicator.presentation.imbalanceStyles!.bullishFilled.fillOpacity = 37;
    indicator.presentation.imbalanceStyles!.bullishFilled.visible = false;
    for (const visible of [null, 0, "false"]) {
      const bad = structuredClone(indicator);
      Object.assign(bad.presentation.imbalanceStyles!.bullishFilled, { visible });
      expect(() => parseChartWorkspace({ ...fresh(), indicators: [bad] })).toThrow();
    }
    let server = fresh(); const writes: unknown[] = [];
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method === "PATCH") {
        const body = JSON.parse(init.body as string) as { revision: number; operation: ChartWorkspaceOperation }; writes.push(body);
        if (body.operation.kind !== "indicators") throw new Error("unexpected address");
        server = { ...server, revision: body.revision + 1, indicators: body.operation.indicators };
      }
      return Promise.resolve(json(server));
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "indicators", indicators: [indicator] });
    await waitFor(() => expect(client!.snapshot().workspace?.revision).toBe(1));
    expect(writes).toEqual([{ revision: 0, operation: { kind: "indicators", indicators: [indicator] } }]);
    expect((await getChartWorkspace(new AbortController().signal)).indicators).toEqual([indicator]);
    indicator.presentation.imbalanceStyles!.bearishOpen.widths["15m"] = 1;
    expect(client.snapshot().workspace!.indicators[0]!.presentation.imbalanceStyles!.bearishOpen.widths["15m"]).toBe(5);
  });
  it("rejects malformed imbalance settings without silently filling unknown periods, states or styles", () => {
    const indicator = createChartIndicator(parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === "imbalance")!, "imbalance-1");
    const invalid: unknown[] = [
      { ...indicator, computation: { ...indicator.computation, version: 2 } },
      ...[[], ["1m"], ["1h", "1h"], ["1h", "1M"]].map((timeframes) => ({ ...indicator, computation: { ...indicator.computation, params: { timeframes, minWidthPercent: 1 } } })),
      ...[-1, Number.NaN, Number.POSITIVE_INFINITY, "1"].map((minWidthPercent) => ({ ...indicator, computation: { ...indicator.computation, params: { timeframes: ["1h"], minWidthPercent } } })),
      ...[undefined, {}, { ...indicator.presentation.imbalanceStyles, futureState: {} }].map((imbalanceStyles) => ({ ...indicator, presentation: { ...indicator.presentation, imbalanceStyles } })),
    ];
    for (const change of [{ fillOpacity: 101 }, { borderOpacity: -1 }, { fillColor: "red" }, { lineStyle: "future" }, { widths: { "1h": 2 } }]) {
      const copy = structuredClone(indicator); Object.assign(copy.presentation.imbalanceStyles!.bearishOpen, change); invalid.push(copy);
    }
    for (const value of invalid) expect(() => parseChartWorkspace({ ...fresh(), indicators: [value] })).toThrow("invalid_chart_workspace_indicators");
    expect(parseChartWorkspace({ ...fresh(), indicators: [indicator] }).indicators).toEqual([indicator]);
  });
  it("restores explicit v1 indicator shapes and old workspace defaults without introducing style into computation", () => {
    const legacy = { revision: 1, selectedInstrumentId: null, pins: [], views: {} };
    expect(parseChartWorkspace(legacy)).toEqual({ ...legacy, indicators: [], rsiPanelRatio: 0.25, zoomTimeframe: "1m", drawingsByInstrument: {}, drawingDefaults: {} });
    const indicators: ChartIndicator[] = [rsi(), { ...rsi(), computation: { instanceId: "pivot:one", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 720, rightMinutes: 720 } }, visible: false }];
    const parsed = parseChartWorkspace({ ...fresh(), indicators, rsiPanelRatio: 0.375 });
    expect(parsed.indicators).toEqual(indicators); expect(parsed.rsiPanelRatio).toBe(0.375);
    const key = computationKey(parsed.indicators[0]!.computation);
    parsed.indicators[0]!.presentation = { color: "#123456", width: 5, lineStyle: "dotted", overbought: 80, oversold: 20 };
    parsed.indicators[0]!.visible = false;
    expect(computationKey(parsed.indicators[0]!.computation)).toBe(key);
    expect(indicators[0]!.presentation.color).toBe("#aBc");
    const divergence: ChartIndicator = { computation: { instanceId: "div:one", definitionId: "rsi-divergence", version: 1, params: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 } }, visible: true,
      presentation: { color: "#7e57c2", width: 1, lineStyle: "solid", overbought: 70, oversold: 30, bullishColor: "#22c55e", bearishColor: "#ef4444", bullishOpacity: 16, bearishOpacity: 16 } };
    const updated = { ...divergence, computation: { ...divergence.computation, version: 2 } };
    expect(parseChartWorkspace({ ...fresh(), indicators: [divergence] }).indicators).toEqual([updated]);
    expect(parseChartWorkspace({ ...fresh(), indicators: [updated] }).indicators).toEqual([updated]);
    expect(divergence.computation.version).toBe(1);
    const invalid = structuredClone(divergence); invalid.presentation.bullishOpacity = 101;
    expect(() => parseChartWorkspace({ ...fresh(), indicators: [invalid] })).toThrow();
  });

  it("fails closed on unknown definitions, versions, params, style, visibility, duplicate IDs and count overflow", () => {
    const invalid: unknown[] = [
      { ...rsi(), computation: { ...rsi().computation, definitionId: "future-rsi" } },
      { ...rsi(), computation: { ...rsi().computation, version: 2 } },
      { ...rsi(), computation: { ...rsi().computation, params: { length: 0 } } },
      { ...rsi(), computation: { ...rsi().computation, params: { length: 10081 } } },
      { ...rsi(), computation: { ...rsi().computation, params: { length: "14" } } },
      { ...rsi(), computation: { ...rsi().computation, params: { length: 14, extra: true } } },
      ...["", "a".repeat(129), "id/unsafe", "іd"].map((instanceId) => ({ ...rsi(), computation: { ...rsi().computation, instanceId } })),
      ...[{ color: "#12é" }, { width: 0 }, { width: 6 }, { width: 1.5 }, { lineStyle: "future" }, { lineStyle: ["solid"] }, { oversold: -1 }, { overbought: 101 }, { overbought: Number.POSITIVE_INFINITY }, { oversold: Number.NaN }, { oversold: 70.5 }, { extra: true }].map((style) => ({ ...rsi(), presentation: { ...rsi().presentation, ...style } })),
      { ...rsi(), visible: "true" }, { ...rsi(), extra: true },
    ];
    for (const indicator of invalid) expect(() => parseChartWorkspace({ ...fresh(), indicators: [indicator] })).toThrow("invalid_chart_workspace_indicators");
    for (const indicators of [null, {}, [rsi(), rsi()], Array.from({ length: 9 }, (_, i) => rsi(14, `id-${i}`))]) expect(() => parseChartWorkspace({ ...fresh(), indicators })).toThrow("invalid_chart_workspace_indicators");
    expect(parseChartWorkspace({ ...fresh(), indicators: Array.from({ length: 8 }, (_, i) => rsi(i % 2 ? 10080 : 1, `id-${i}`)) }).indicators).toHaveLength(8);
  });

  it("validates rather than clamps final panel ratios, including nonfinite or explicit null values", () => {
    for (const ratio of [0.15, 0.25, 0.5]) expect(parseChartWorkspace({ ...fresh(), rsiPanelRatio: ratio }).rsiPanelRatio).toBe(ratio);
    for (const ratio of [0.149, 0.501, Number.NaN, Number.POSITIVE_INFINITY, null, "0.25", undefined]) expect(() => parseChartWorkspace({ ...fresh(), rsiPanelRatio: ratio })).toThrow("invalid_chart_rsi_panel_ratio");
  });

  it("coalesces both new addresses, retains one in-flight predecessor and snapshots mutable caller settings", async () => {
    let server = { ...fresh(), pins: [{ instrumentId: 1, color: null }], views: { 1: { timeframe: "1m" as const, from: null, to: null, priceRange: null } } } as ChartWorkspace;
    const writes: { revision: number; operation: ChartWorkspaceOperation }[] = [];
    let finish: (() => void) | undefined;
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method !== "PATCH") return Promise.resolve(json(server));
      const body = JSON.parse(init.body as string) as { revision: number; operation: ChartWorkspaceOperation }; writes.push(body);
      const response = () => {
        expect(body.revision).toBe(server.revision);
        if (body.operation.kind === "indicators") server = { ...server, indicators: body.operation.indicators };
        if (body.operation.kind === "rsiPanelRatio") server = { ...server, rsiPanelRatio: body.operation.rsiPanelRatio };
        server = { ...server, revision: server.revision + 1 }; return json(server);
      };
      if (writes.length === 1) return new Promise<Response>((resolve) => { finish = () => resolve(response()); });
      return Promise.resolve(response());
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "indicators", indicators: [rsi(14)] });
    client.update({ kind: "indicators", indicators: [rsi(20)] });
    const final = [rsi(30)]; final[0]!.visible = false;
    client.update({ kind: "indicators", indicators: final }); final[0]!.presentation.color = "#000";
    client.update({ kind: "rsiPanelRatio", rsiPanelRatio: 0.2 }); client.update({ kind: "rsiPanelRatio", rsiPanelRatio: 0.3 });
    expect(client.snapshot().workspace?.indicators).toEqual([{ ...rsi(30), visible: false }]);
    expect(client.snapshot().workspace?.rsiPanelRatio).toBe(0.3); expect(writes).toHaveLength(1);
    finish!(); await waitFor(() => expect(client!.snapshot().saving).toBe(false));
    expect(writes.map(({ operation }) => operation.kind)).toEqual(["indicators", "indicators", "rsiPanelRatio"]);
    expect(writes.map(({ revision }) => revision)).toEqual([0, 1, 2]);
    expect(server.indicators).toEqual([{ ...rsi(30), visible: false }]); expect(server.rsiPanelRatio).toBe(0.3);
    expect(server.selectedInstrumentId).toBe(1); expect(server.pins).toEqual([{ instrumentId: 1, color: null }]); expect(server.views[1]?.timeframe).toBe("1m");
    client.update({ kind: "indicators", indicators: server.indicators }); client.update({ kind: "rsiPanelRatio", rsiPanelRatio: 0.3 }); expect(writes).toHaveLength(3);
  });

  it("reloads authoritative indicators and ratio on conflict without replaying either queued address", async () => {
    let reads = 0; let writes = 0;
    const authoritative = { ...fresh(), revision: 9, indicators: [rsi(50)], rsiPanelRatio: 0.4 };
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method === "PATCH") { writes += 1; return Promise.resolve(json({ error: "chart_workspace_conflict" }, 409)); }
      reads += 1; return Promise.resolve(json(reads === 1 ? fresh() : authoritative));
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "indicators", indicators: [rsi(20)] }); client.update({ kind: "rsiPanelRatio", rsiPanelRatio: 0.2 });
    await waitFor(() => expect(client!.snapshot().workspace?.revision).toBe(9));
    expect(client.snapshot().workspace).toEqual(authoritative); expect(writes).toBe(1); expect(reads).toBe(2);
  });

  it.each(["indicators", "rsiPanelRatio"] as const)("replaces every mutable %s predecessor after a failed in-flight write, without auto-retry or reordering other addresses", async (kind) => {
    let server = fresh();
    const writes: { revision: number; operation: ChartWorkspaceOperation }[] = [];
    let failFirst: (() => void) | undefined;
    const operation = (version: number): ChartWorkspaceOperation => kind === "indicators"
      ? { kind, indicators: [rsi(10 + version * 10)] }
      : { kind, rsiPanelRatio: [0.2, 0.25, 0.3, 0.35][version - 1]! };
    const select: ChartWorkspaceOperation = { kind: "select", instrumentId: 2 };
    const pins: ChartWorkspaceOperation = { kind: "pins", pins: [{ instrumentId: 2, color: "#abc" }] };
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method !== "PATCH") return Promise.resolve(json(server));
      const body = JSON.parse(init.body as string) as { revision: number; operation: ChartWorkspaceOperation }; writes.push(body);
      if (writes.length === 1) return new Promise<Response>((resolve) => { failFirst = () => resolve(json({}, 503)); });
      expect(body.revision).toBe(server.revision);
      const next = body.operation;
      if (next.kind === "indicators") server = { ...server, indicators: next.indicators };
      if (next.kind === "rsiPanelRatio") server = { ...server, rsiPanelRatio: next.rsiPanelRatio };
      if (next.kind === "select") server = { ...server, selectedInstrumentId: next.instrumentId };
      if (next.kind === "pins") server = { ...server, pins: next.pins };
      server = { ...server, revision: server.revision + 1 };
      return Promise.resolve(json(server));
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update(operation(1)); // A1 stays in flight while A2/A3 coalesce behind it.
    client.update(select); client.update(operation(2)); client.update(pins); client.update(operation(3));
    expect(writes).toEqual([{ revision: 0, operation: operation(1) }]);
    failFirst!();
    await waitFor(() => { expect(client!.snapshot().saveError).toContain("503"); expect(client!.snapshot().saving).toBe(false); });
    client.update(operation(4)); // A1 is now mutable too; no older A3 may remain.
    expect(client.snapshot().saveError).toContain("503"); expect(writes).toHaveLength(1);
    client.retry();
    await waitFor(() => { expect(client!.snapshot().saving).toBe(false); expect(client!.snapshot().saveError).toBeNull(); });
    expect(writes).toEqual([
      { revision: 0, operation: operation(1) },
      { revision: 0, operation: operation(4) },
      { revision: 1, operation: select },
      { revision: 2, operation: pins },
    ]);
    const newest = operation(4);
    if (newest.kind === "indicators") expect(server.indicators).toEqual(newest.indicators);
    if (newest.kind === "rsiPanelRatio") expect(server.rsiPanelRatio).toBe(newest.rsiPanelRatio);
    expect(client.snapshot().workspace).toEqual(server);
  });

  it("rejects invalid new operations before sending or optimistic updates and surfaces bounded server validation codes", async () => {
    const fetch = vi.fn((_url: string, init?: RequestInit) => Promise.resolve(init?.method === "PATCH" ? json({ error: "invalid_chart_workspace_indicators" }, 400) : json(fresh())));
    vi.stubGlobal("fetch", fetch);
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "rsiPanelRatio", rsiPanelRatio: Number.NaN });
    expect(client.snapshot().saveError).toContain("invalid_chart_rsi_panel_ratio"); expect(client.snapshot().workspace).toEqual(fresh()); expect(fetch).toHaveBeenCalledTimes(1);
    await expect(patchChartWorkspace(0, { kind: "indicators", indicators: [rsi(0)] }, new AbortController().signal)).rejects.toThrow("invalid_chart_workspace_indicators");
    expect(fetch).toHaveBeenCalledTimes(1);
    await expect(patchChartWorkspace(0, { kind: "indicators", indicators: [rsi()] }, new AbortController().signal)).rejects.toThrow("invalid_chart_workspace_indicators");
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it("bounds workspace response bytes before parsing JSON", async () => {
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response("x".repeat(MAX_WORKSPACE_RESPONSE_BYTES + 1)))));
    await expect(getChartWorkspace(new AbortController().signal)).rejects.toThrow("лимит размера");
  });

  it("serializes addressed operations and never lets an older ACK replace a newer selection", async () => {
    let server = fresh();
    const writes: { revision: number; operation: ChartWorkspaceOperation }[] = [];
    let finish: (() => void) | undefined;
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method !== "PATCH") return Promise.resolve(json(server));
      const body = JSON.parse(init.body as string) as { revision: number; operation: ChartWorkspaceOperation }; writes.push(body);
      expect(init.credentials).toBe("same-origin"); expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
      const response = () => {
        expect(body.revision).toBe(server.revision);
        if (body.operation.kind === "select") server = { ...server, selectedInstrumentId: body.operation.instrumentId };
        if (body.operation.kind === "view") server = { ...server, views: { ...server.views, [body.operation.instrumentId]: body.operation.view } };
        server = { ...server, revision: server.revision + 1 }; return json(server);
      };
      if (writes.length === 1) return new Promise<Response>((resolve) => { finish = () => resolve(response()); });
      return Promise.resolve(response());
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "select", instrumentId: 2 });
    client.update({ kind: "view", instrumentId: 2, view: { timeframe: "5m", from: 600, to: 1200, priceRange: { min: 3, max: 7 } } });
    client.update({ kind: "select", instrumentId: 3 });
    expect(client.snapshot().workspace?.selectedInstrumentId).toBe(3); expect(writes).toHaveLength(1);
    finish!(); await waitFor(() => expect(client!.snapshot().saving).toBe(false));
    expect(writes.map((body) => body.revision)).toEqual([0, 1, 2]);
    expect(client.snapshot().workspace?.selectedInstrumentId).toBe(3);
    expect(server.views[2]?.timeframe).toBe("5m");
  });
  it("reloads after conflict and discards queued stale values without replaying them", async () => {
    let reads = 0; let writes = 0;
    const authoritative = { ...fresh(), revision: 9, selectedInstrumentId: 3 };
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method === "PATCH") { writes += 1; return Promise.resolve(json({ error: "chart_workspace_conflict" }, 409)); }
      reads += 1; return Promise.resolve(json(reads === 1 ? fresh() : authoritative));
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "select", instrumentId: 2 }); client.update({ kind: "pins", pins: [{ instrumentId: 2, color: "#ee3322" }] });
    await waitFor(() => expect(client!.snapshot().workspace?.revision).toBe(9));
    expect(writes).toBe(1); expect(reads).toBe(2); expect(client.snapshot().workspace?.selectedInstrumentId).toBe(3);
    expect(client.snapshot().workspace?.pins).toEqual([]); expect(client.snapshot().notice).toContain("другой вкладке");
  });
  it("shows a save failure and retries only by explicit action using the same revision", async () => {
    let writes = 0;
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      if (init?.method !== "PATCH") return Promise.resolve(json(fresh()));
      writes += 1;
      return Promise.resolve(writes === 1 ? json({}, 503) : json({ ...fresh(), revision: 1, pins: [{ instrumentId: 1, color: "#123456" }] }));
    }));
    client = new ChartWorkspaceClient(); client.start(); await waitFor(() => expect(client!.snapshot().kind).toBe("ready"));
    client.update({ kind: "pins", pins: [{ instrumentId: 1, color: "#123456" }] });
    await waitFor(() => expect(client!.snapshot().saveError).toContain("503")); expect(writes).toBe(1);
    client.retry(); await waitFor(() => expect(client!.snapshot().workspace?.revision).toBe(1));
    expect(writes).toBe(2); expect(client.snapshot().saveError).toBeNull();
  });
  it("matches backend limits of 100 pins and 500 instrument views, including short hex colors", () => {
    const pin = { instrumentId: 1, color: "#abc" };
    expect(parseChartWorkspace({ ...fresh(), pins: [pin] }).pins).toEqual([pin]);
    expect(() => parseChartWorkspace({ ...fresh(), pins: Array.from({ length: 101 }, (_, index) => ({ instrumentId: index + 1, color: null })) })).toThrow();
    const views = Object.fromEntries(Array.from({ length: 501 }, (_, index) => [index + 1, { timeframe: "1m", from: null, to: null, priceRange: null }]));
    expect(() => parseChartWorkspace({ ...fresh(), views })).toThrow();
  });

  it("rejects malformed workspace views and duplicate pins instead of restoring corrupted state", () => {
    expect(() => parseChartWorkspace({ ...fresh(), views: { 1: { timeframe: "3m", from: null, to: null, priceRange: null } } })).toThrow();
    expect(() => parseChartWorkspace({ ...fresh(), pins: [{ instrumentId: 1, color: null }, { instrumentId: 1, color: null }] })).toThrow();
  });
});
