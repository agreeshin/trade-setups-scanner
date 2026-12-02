import { afterEach, describe, expect, it, vi } from "vitest";
import { chartIndicatorCatalogFixture, chartIndicatorResponseFixture, divergenceComputation, pivotComputation, rsiComputation } from "../../test/chart-indicator-fixture";
import { computationKey, createChartIndicator, getIndicatorCatalog, parseIndicatorCatalog, parseIndicatorResponse, requestChartIndicators, type IndicatorScope } from "./chart-indicators";
const scope: IndicatorScope = { instrumentId: 7, timeframe: "1m", from: 60_000, to: 72_000, asOf: 73_200 };
afterEach(() => vi.unstubAllGlobals());
describe("server-only indicator wire", () => {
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
    const fetch = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>((url) => Promise.resolve(new Response(JSON.stringify(url.endsWith("/indicators") ? chartIndicatorCatalogFixture : response)))); vi.stubGlobal("fetch", fetch);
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
