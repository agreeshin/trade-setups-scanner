import { afterEach, describe, expect, it, vi } from "vitest";
import { chartIndicatorCatalogFixture, chartIndicatorResponseFixture, divergenceComputation, geometryCatalog, imbalanceComputation, pivotComputation, rsiComputation, triangleComputation } from "../../test/chart-indicator-fixture";
import { IMBALANCE_TIMEFRAMES, MAX_INDICATOR_ITEMS, computationKey, createChartIndicator, getIndicatorCatalog, imbalanceSegmentKey, parseIndicatorCatalog, parseIndicatorResponse, requestChartIndicators, type IndicatorScope } from "./chart-indicators";
const scope: IndicatorScope = { instrumentId: 7, timeframe: "1m", from: 60_000, to: 72_000, asOf: 73_200 };
afterEach(() => vi.unstubAllGlobals());
describe("server-only indicator wire", () => {
  it("requests each triangle catalog version explicitly", async () => {
    const fetch = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>((url) => Promise.resolve(new Response(JSON.stringify(url.endsWith("?triangleVersion=1") ? chartIndicatorCatalogFixture : geometryCatalog))));
    vi.stubGlobal("fetch", fetch);
    const v1 = await getIndicatorCatalog(new AbortController().signal, 1);
    const v2 = await getIndicatorCatalog(new AbortController().signal, 2);
    expect(fetch).toHaveBeenCalledWith("/v1/chart/indicators?triangleVersion=1", expect.anything());
    expect(fetch).toHaveBeenCalledWith("/v1/chart/indicators?triangleVersion=2", expect.anything());
    expect(v1.definitions.find(d => d.id === "triangles_bullish")!.version).toBe(1);
    expect(v2.definitions.find(d => d.id === "triangles_bullish")!.version).toBe(2);
  });
  it("keeps directional identities, ordered periods and server geometry separate from legacy", () => {
    const catalog = parseIndicatorCatalog(chartIndicatorCatalogFixture);
    const pair = (["triangles_bullish", "triangles_bearish"] as const).map(id => {
      const def = catalog.definitions.find(d => d.id === id)!;
      const { computation } = createChartIndicator(def, id);
      if (computation.definitionId !== id) throw new Error("fixture");
      const other = id === "triangles_bullish" ? "bearish" : "bullish";
      expect(Object.keys(computation.params).filter(k => /^(bullish|bearish)/.test(k))).toHaveLength(3);
      expect(computationKey(computation)).not.toBe(computationKey({ ...computation, params: { ...computation.params, timeframes: [...computation.params.timeframes].reverse() } }));
      expect(() => parseIndicatorCatalog({ ...catalog, definitions: [{ ...def, parameters: [...def.parameters, { name: other, kind: "boolean", default: false }] }] })).toThrow();
      for (const change of [{ direction: other }, { direction: "neutral" }, { state: other === "bearish" ? "breakoutDown" : "breakoutUp" }]) {
        const bad = chartIndicatorResponseFixture(scope, [computation]);
        Object.assign(bad.instances[0]!.triangles![0]!, change);
        expect(() => parseIndicatorResponse(bad, scope, [computation])).toThrow();
      }
      for (const change of [{ [other]: false }, { [`${other}Ascending`]: false }, { atrPeriod: 52 }]) {
        const bad = structuredClone(chartIndicatorResponseFixture(scope, [computation]));
        Object.assign(bad.instances[0]!.instance.params, change);
        expect(() => parseIndicatorResponse(bad, scope, [computation])).toThrow();
      }
      const disabled = structuredClone(computation);
      Object.assign(disabled.params, { [other === "bearish" ? "bullishAscending" : "bearishAscending"]: false });
      const wrong = chartIndicatorResponseFixture(scope, [disabled]);
      wrong.instances[0]!.triangles![0]!.kind = "ascending";
      expect(() => parseIndicatorResponse(wrong, scope, [disabled])).toThrow();
      return computation;
    });
    expect(new Set(pair.map(c => computationKey({ ...c, instanceId: "same" }))).size).toBe(2);
    const all = [...pair, triangleComputation];
    const response = chartIndicatorResponseFixture(scope, all);
    expect(parseIndicatorResponse(response, scope, all).instances).toEqual(response.instances);
  });
  it("creates triangles v1 with every PRD default, explicit styles and order-sensitive timeframes", () => {
    const definition = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === "triangles")!;
    const indicator = createChartIndicator(definition, "triangle-1"); expect(indicator.computation).toEqual(triangleComputation);
    expect(indicator.presentation.triangleStyle).toEqual({ bullishColor: "#22c55e", bullishWidth: 2, bullishLineStyle: "solid", bearishColor: "#ef4444", bearishWidth: 2, bearishLineStyle: "solid", bullishArrowColor: "#22c55e", bearishArrowColor: "#ef4444", neutralArrowColor: "#eab308", arrowSize: 12, bullishTextColor: "#22c55e", bearishTextColor: "#ef4444", textSize: 11, showTouches: true, showPole: true, showAvailableAt: true, showCompleted: true, showInvalidated: true });
    expect(computationKey({ ...triangleComputation, params: { ...triangleComputation.params, timeframes: ["15m", "5m", "30m", "1h", "4h"] } })).not.toBe(computationKey(triangleComputation));
    expect(() => parseIndicatorCatalog({ ...chartIndicatorCatalogFixture, definitions: [{ ...definition, parameters: definition.parameters.filter((parameter) => parameter.name !== "touchAtr") }] })).toThrow("Некорректное");
  });
  it("parses frozen triangle geometry and rejects future, duplicate, malformed and unselected output", () => {
    const response = chartIndicatorResponseFixture(scope, [triangleComputation]); const triangle = response.instances[0]!.triangles![0]!;
    expect(parseIndicatorResponse(response, scope, [triangleComputation]).instances[0]!.triangles![0]).toEqual(triangle);
    for (const change of [{ availableAt: scope.asOf + 1 }, { timeframe: "2m" }, { upperEnd: "99" }, { compressionPct: 101 }, { state: "forming" }]) {
      const copy = structuredClone(response); Object.assign(copy.instances[0]!.triangles![0]!, change); expect(() => parseIndicatorResponse(copy, scope, [triangleComputation])).toThrow("несовместимый");
    }
    const duplicate = structuredClone(response); duplicate.instances[0]!.triangles!.push(structuredClone(triangle)); expect(() => parseIndicatorResponse(duplicate, scope, [triangleComputation])).toThrow();
    const missing = structuredClone(response); delete missing.instances[0]!.triangles; expect(() => parseIndicatorResponse(missing, scope, [triangleComputation])).toThrow();
    const foreign = chartIndicatorResponseFixture(scope, [rsiComputation]); foreign.instances[0]!.triangles = [triangle]; expect(() => parseIndicatorResponse(foreign, scope, [rsiComputation])).toThrow();
  });
  it("keeps the breakout geometry when a later retest becomes known", () => {
    const response = chartIndicatorResponseFixture(scope, [triangleComputation]);
    const triangle = response.instances[0]!.triangles![0]!;
    const parse = () => parseIndicatorResponse(response, scope, [triangleComputation]);
    const endAt = triangle.endAt;
    for (const state of ["breakoutUp", "breakoutDown"] as const) {
      triangle.state = state;
      triangle.direction = state === "breakoutUp" ? "bullish" : "bearish";
      triangle.retestAt = scope.asOf;
      expect(parse().instances[0]!.triangles![0]).toMatchObject({ endAt, retestAt: scope.asOf });
      for (const at of [endAt - 1, endAt, scope.asOf + 1]) {
        triangle.retestAt = at;
        expect(parse).toThrow("несовместимый");
      }
    }
    triangle.state = "active";
    triangle.retestAt = scope.asOf;
    expect(parse).toThrow("несовместимый");
  });
  it("creates multi-timeframe imbalance v1 defaults and keeps all four independent styles out of computation identity", () => {
    const definition = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === "imbalance")!;
    const indicator = createChartIndicator(definition, "imbalance-1");
    expect(indicator.computation).toEqual(imbalanceComputation);
    const styles = indicator.presentation.imbalanceStyles!;
    expect(styles.bearishOpen).toMatchObject({ borderColor: "#ef4444", fillColor: "#ef4444", lineStyle: "dashed" });
    expect(styles.bullishOpen).toMatchObject({ borderColor: "#22c55e", lineStyle: "dashed" });
    expect(styles.bearishFilled).toMatchObject({ borderColor: "#eab308", lineStyle: "dotted" });
    expect(styles.bullishFilled).toMatchObject({ borderColor: "#38bdf8", lineStyle: "dotted" });
    expect(IMBALANCE_TIMEFRAMES.map((tf) => styles.bearishOpen.widths[tf])).toEqual([1, 1, 2, 2, 3, 3, 4]);
    const key = computationKey(indicator.computation); styles.bearishFilled.widths["1w"] = 5; styles.bullishOpen.fillOpacity = 39;
    expect(styles.bullishFilled.widths["1w"]).toBe(4); expect(computationKey(indicator.computation)).toBe(key);
    expect(computationKey({ ...imbalanceComputation, params: { ...imbalanceComputation.params, timeframes: ["1w", "1d", "4h", "1h"] } })).toBe(key);
    expect(computationKey({ ...imbalanceComputation, params: { ...imbalanceComputation.params, minWidthPercent: 0.125 } })).not.toBe(key);
    expect(parseIndicatorCatalog({ ...chartIndicatorCatalogFixture, definitions: [{ ...definition, version: 2 }] }).definitions).toEqual([]);
  });
  it("preserves mixed source periods and split rectangles with the same zone ID without computing or thresholding remainders", async () => {
    const base = chartIndicatorResponseFixture(scope, [imbalanceComputation]);
    const fragments = base.instances[0]!.imbalanceSegments!;
    fragments[0]!.lower = "120.00000001"; // A remainder narrower than 1% is still a server-owned rectangle.
    const fetch = vi.fn<(_url: string, _init?: RequestInit) => Promise<Response>>(() => Promise.resolve(new Response(JSON.stringify(base)))); vi.stubGlobal("fetch", fetch);
    const parsed = await requestChartIndicators(scope, [imbalanceComputation], new AbortController().signal);
    expect(parsed.instances[0]!.imbalanceSegments).toEqual(fragments);
    expect(fragments.map((segment) => segment.timeframe)).toEqual(["1h", "1h", "4h"]);
    expect(new Set(fragments.map(imbalanceSegmentKey)).size).toBe(3);
    const init = fetch.mock.calls[0]![1] as unknown as RequestInit;
    expect(JSON.parse(init.body as string)).toEqual({ scope, instances: [imbalanceComputation] });
  });
  it("fails closed for malformed/missing imbalance geometry, duplicate fragments, unselected periods, future ends and response overflow", () => {
    const base = chartIndicatorResponseFixture(scope, [imbalanceComputation]);
    const invalid = [
      { lower: "120.00000002" }, { lower: "0" }, { upper: "NaN" }, { upper: "120.00000003" }, { originalLower: "110.00000002" },
      { lower: "115.00000000000000002", upper: "115.00000000000000001" }, { direction: "sideways" }, { timeframe: "30m" },
      { startAt: scope.to }, { endAt: scope.asOf + 60 }, { endAt: scope.from - 60 }, { endAt: scope.from - 120 },
    ];
    for (const change of invalid) {
      const copy = structuredClone(base); Object.assign(copy.instances[0]!.imbalanceSegments![0]!, change);
      expect(() => parseIndicatorResponse(copy, scope, [imbalanceComputation])).toThrow("несовместимый");
    }
    const missing = structuredClone(base); delete missing.instances[0]!.imbalanceSegments;
    expect(() => parseIndicatorResponse(missing, scope, [imbalanceComputation])).toThrow();
    const duplicate = structuredClone(base); duplicate.instances[0]!.imbalanceSegments!.push(duplicate.instances[0]!.imbalanceSegments![0]!);
    expect(() => parseIndicatorResponse(duplicate, scope, [imbalanceComputation])).toThrow();
    const overflow = structuredClone(base); overflow.instances[0]!.imbalanceSegments = Array.from({ length: MAX_INDICATOR_ITEMS + 1 }, () => base.instances[0]!.imbalanceSegments![0]!);
    expect(() => parseIndicatorResponse(overflow, scope, [imbalanceComputation])).toThrow();
    const other = chartIndicatorResponseFixture(scope, [rsiComputation]); other.instances[0]!.imbalanceSegments = base.instances[0]!.imbalanceSegments!;
    expect(() => parseIndicatorResponse(other, scope, [rsiComputation])).toThrow();
  });
  it("takes v1 defaults/ranges from catalog and does not reinterpret an unknown version", () => {
    const catalog = parseIndicatorCatalog(chartIndicatorCatalogFixture);
    expect(createChartIndicator(catalog.definitions[0]!, "one").computation).toEqual({ ...pivotComputation, instanceId: "one" });
    const rsi = createChartIndicator(catalog.definitions[1]!, "two"); expect(rsi.presentation).toMatchObject({ overbought: 70, oversold: 30 });
    const divergence = createChartIndicator(catalog.definitions[2]!, "three");
    expect(divergence.computation).toEqual({ ...divergenceComputation, instanceId: "three" });
    expect(divergence.presentation).toMatchObject({ bullishColor: "#22c55e", bearishColor: "#ef4444", bullishOpacity: 16, bearishOpacity: 16 });
    expect(parseIndicatorCatalog({ ...chartIndicatorCatalogFixture, definitions: [{ ...chartIndicatorCatalogFixture.definitions[0], version: 3 }] }).definitions).toEqual([]);
    const v2 = parseIndicatorCatalog({ ...chartIndicatorCatalogFixture, definitions: [{ ...chartIndicatorCatalogFixture.definitions[0], version: 2, parameters: [...chartIndicatorCatalogFixture.definitions[0]!.parameters, { name: "confirmationMinutes", kind: "integer", default: 60, minimum: 1, maximum: 1440 }] }] });
    expect(createChartIndicator(v2.definitions[0]!, "one").computation).toEqual({ ...pivotComputation, instanceId: "one", version: 2, params: { ...pivotComputation.params, confirmationMinutes: 60 } });
    expect(() => parseIndicatorCatalog({ ...chartIndicatorCatalogFixture, schemaVersion: 2 })).toThrow("Неподдерживаемый");
  });
  it("authenticates catalog/POST, excludes presentation and preserves exact decimal strings and gaps", async () => {
    const response = chartIndicatorResponseFixture(scope, [rsiComputation, pivotComputation]);
    const fetch = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>((url) => Promise.resolve(new Response(JSON.stringify(url.endsWith("/indicators?triangleVersion=2") ? chartIndicatorCatalogFixture : response)))); vi.stubGlobal("fetch", fetch);
    const signal = new AbortController().signal;
    await getIndicatorCatalog(signal);
    const result = await requestChartIndicators(scope, [rsiComputation, pivotComputation], signal);
    expect(result.instances[0]!.values[0]!.value).toBe("20.12345678");
    expect(result.instances[0]!.values[80]!.value).toBeNull();
    const init = fetch.mock.calls[1]![1] as unknown as RequestInit;
    expect(init).toMatchObject({ credentials: "same-origin", signal, method: "POST" });
    expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
    if (typeof init.body !== "string") throw new Error("Expected JSON request body");
    expect(JSON.parse(init.body)).toEqual({ scope, instances: [rsiComputation, pivotComputation] });
  });
  it("accepts late-confirmed geometry only at the server's chosen knowledge horizon", () => {
    const window = { ...scope, to: 60_120, asOf: 60_600 };
    const response = chartIndicatorResponseFixture(window, [pivotComputation]);
    response.instances[0]!.objects = [{ id: "late", anchorAt: 60_060, availableAt: 60_300, price: "115.12345678", endedAt: null, endAvailableAt: null, activeAtFrom: false }];
    expect(parseIndicatorResponse(response, window, [pivotComputation]).instances[0]!.objects[0]!.availableAt).toBeGreaterThan(window.to);
    expect(() => parseIndicatorResponse({ ...response, scope: { ...window, asOf: window.to } }, { ...window, asOf: window.to }, [pivotComputation])).toThrow("несовместимый");
  });
  it("parses core DivergenceZone wire objects and rejects malformed zone geometry", () => {
    const response = chartIndicatorResponseFixture(scope, [divergenceComputation]);
    const parsed = parseIndicatorResponse(response, scope, [divergenceComputation]);
    const zones = parsed.instances[0]!.zones!;
    expect(zones).toHaveLength(2);
    expect(zones[0]).toMatchObject({ id: "saved-zone-1", direction: "bearish", startAt: scope.from, endAt: scope.from + 120, throughAt: scope.from + 60, multiplicity: 2, endReason: "broken", anchor: { priceAt: scope.from, rsiAt: scope.from } });
    expect(zones[1]).toMatchObject({ id: "saved-zone-2", direction: "bullish", endAt: null, endReason: null, throughAt: Math.min(scope.to - 60, scope.asOf), multiplicity: 3 });
    for (const change of [
      (value: ReturnType<typeof chartIndicatorResponseFixture>) => { value.instances[0]!.zones![0]!.throughAt = scope.from - 60; },
      (value: ReturnType<typeof chartIndicatorResponseFixture>) => { value.instances[0]!.zones![0]!.endReason = null; },
      (value: ReturnType<typeof chartIndicatorResponseFixture>) => { value.instances[0]!.zones![0]!.id = "saved-zone-2"; },
      (value: ReturnType<typeof chartIndicatorResponseFixture>) => { value.instances[0]!.zones![0]!.multiplicity = 0; },
    ]) {
      const value = structuredClone(response); change(value); expect(() => parseIndicatorResponse(value, scope, [divergenceComputation])).toThrow();
    }
  });
  it("rejects wrong scope/identity, duplicates, causally future ends and missing unavailable outputs", () => {
    const base = chartIndicatorResponseFixture(scope, [pivotComputation]);
    expect(() => parseIndicatorResponse({ ...base, scope: { ...scope, instrumentId: 8 } }, scope, [pivotComputation])).toThrow();
    expect(() => parseIndicatorResponse(base, scope, [{ ...pivotComputation, params: { leftMinutes: 1, rightMinutes: 2 } }])).toThrow();
    for (const change of [(value: typeof base) => { value.instances[0]!.objects.push(value.instances[0]!.objects[0]!); }, (value: typeof base) => { value.instances[0]!.objects[0]!.endAvailableAt = scope.asOf + 60; }, (value: typeof base) => { value.nextCursor = "more" as unknown as null; }]) {
      const value = structuredClone(base); change(value); expect(() => parseIndicatorResponse(value, scope, [pivotComputation])).toThrow();
    }
    const rsi = chartIndicatorResponseFixture(scope, [rsiComputation]); rsi.instances[0]!.outputs.pop(); expect(() => parseIndicatorResponse(rsi, scope, [rsiComputation])).toThrow();
  });
  it("keeps style outside computation identity and refuses >1000 buckets before POST", async () => {
    const config = createChartIndicator(parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions[1]!, "rsi");
    expect(computationKey(config.computation)).toBe(computationKey({ ...config, presentation: { ...config.presentation, width: 5 } }.computation));
    const fetch = vi.fn(); vi.stubGlobal("fetch", fetch);
    await expect(requestChartIndicators({ ...scope, to: scope.from + 1001 * 60 }, [rsiComputation], new AbortController().signal)).rejects.toThrow("приблизьте"); expect(fetch).not.toHaveBeenCalled();
  });
  it("surfaces retryable HTTP failures as failure, not empty output", async () => {
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ error: "indicator_resource_limit" }), { status: 422 }))));
    await expect(requestChartIndicators(scope, [rsiComputation], new AbortController().signal)).rejects.toThrow("HTTP 422 · indicator_resource_limit");
  });
});
