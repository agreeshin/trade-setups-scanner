import { describe, expect, it } from "vitest";
import { indicatorDue, mergeIndicatorPage, sameIndicatorResult } from "./chart-indicator-layers";
import type { IndicatorComputation, IndicatorRay, IndicatorResult, IndicatorTriangle } from "./chart-indicators";

const pivot = { instanceId: "pivot", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 720, rightMinutes: 720 } } as IndicatorComputation;
const bull = { instanceId: "bull", definitionId: "triangles_bullish", version: 1, params: { timeframes: ["5m"] } } as unknown as IndicatorComputation;
const imbalance = { instanceId: "imbalance", definitionId: "imbalance", version: 1, params: { timeframes: ["1h"], minWidthPercent: 1 } } as IndicatorComputation;
const ray = (id: string, anchorAt: number, endedAt: number | null = null): IndicatorRay =>
  ({ id, anchorAt, availableAt: anchorAt + 60, price: "100", endedAt, endAvailableAt: endedAt === null ? null : endedAt + 60, activeAtFrom: true });
const result = (instance: IndicatorComputation, objects: IndicatorRay[] = [], triangles?: IndicatorTriangle[]): IndicatorResult =>
  ({ instance, quality: { status: "ready" }, outputs: [], values: [], objects, events: [], ...(triangles ? { triangles } : {}) });
const triangle = (id: string, startAt: number, endAt = startAt + 900): IndicatorTriangle =>
  ({ id, timeframe: "5m", kind: "symmetrical", direction: "bullish", state: "active", startAt, availableAt: startAt + 300, endAt,
    upperStart: "120", upperEnd: "110", lowerStart: "90", lowerEnd: "100", touches: [], compressionPct: 50, poleRatio: 1.5, pole: null, retestAt: null });
const domain = { from: 0, to: 10_000 };

describe("incremental indicator layer merge", () => {
  it("refreshes a layer only after its own calculation period closes", () => {
    const bull15 = { ...bull, params: { timeframes: ["15m"] } } as unknown as IndicatorComputation;
    const imbalance = { instanceId: "imbalance", definitionId: "imbalance", version: 1, params: { timeframes: ["1h"], minWidthPercent: 1 } } as IndicatorComputation;
    const rsi = { instanceId: "rsi", definitionId: "rsi-wilder", version: 1, params: { length: 14 } } as IndicatorComputation;
    expect(indicatorDue(bull15, 60_000, 60_060, "1m")).toBe(false);
    expect(indicatorDue(bull15, 60_000, 60_900, "1m")).toBe(true);
    expect(indicatorDue(pivot, 60_000, 60_060, "1m")).toBe(true);
    expect(indicatorDue(imbalance, 60_000, 60_060, "1m")).toBe(true);
    expect(indicatorDue(imbalance, 60_000, 63_600, "1m")).toBe(true);
    expect(indicatorDue(rsi, 60_000, 60_060, "5m")).toBe(false);
    expect(indicatorDue(rsi, 60_000, 60_300, "5m")).toBe(true);
  });
  it("accepts the first page and reports a change", () => {
    const page = result(pivot, [ray("a", 100)]);
    const merged = mergeIndicatorPage(undefined, page, { from: 0, to: 500 }, domain);
    expect(merged.changed).toBe(true);
    expect(merged.result.objects.map((item) => item.id)).toEqual(["a"]);
  });
  it("keeps objects outside the page interval and appends only new ones", () => {
    const first = result(pivot, [ray("old", 100)]);
    const second = result(pivot, [ray("new", 700)]);
    const merged = mergeIndicatorPage(first, second, { from: 500, to: 1000 }, domain);
    expect(merged.changed).toBe(true);
    expect(merged.result.objects.map((item) => item.id)).toEqual(["old", "new"]);
  });
  it("returns the previous identity for an identical repeated page", () => {
    const first = mergeIndicatorPage(undefined, result(pivot, [ray("a", 100)]), { from: 0, to: 500 }, domain).result;
    const repeated = mergeIndicatorPage(first, result(pivot, [ray("a", 100)]), { from: 0, to: 500 }, domain);
    expect(repeated.changed).toBe(false);
    expect(repeated.result).toBe(first);
  });
  it("updates an open object and retains an untouched neighbour", () => {
    const first = result(pivot, [ray("open", 100), ray("untouched", 700)]);
    const second = result(pivot, [ray("open", 100, 800), ray("added", 900)]);
    const merged = mergeIndicatorPage(first, second, { from: 0, to: 500 }, domain);
    expect(merged.changed).toBe(true);
    expect(merged.result.objects.find((item) => item.id === "open")?.endedAt).toBe(800);
    expect(merged.result.objects.find((item) => item.id === "untouched")).toBeDefined();
    expect(merged.result.objects.find((item) => item.id === "added")).toBeDefined();
  });
  it("keeps an existing triangle and adds a newly available figure", () => {
    const first = result(bull, [], [triangle("existing", 100)]);
    const second = result(bull, [], [triangle("fresh", 700)]);
    const merged = mergeIndicatorPage(first, second, { from: 500, to: 1000 }, domain);
    expect(merged.changed).toBe(true);
    expect(merged.result.triangles!.map((item) => item.id)).toEqual(["existing", "fresh"]);
  });
  it("replaces an open imbalance remainder when its boundaries shrink", () => {
    const root = { timeframe: "1h" as const, direction: "bearish" as const, originalLower: "100", originalUpper: "120", startAt: 100 };
    const first: IndicatorResult = { instance: imbalance, quality: { status: "ready" }, outputs: [], values: [], objects: [], events: [],
      imbalanceSegments: [{ ...root, id: "old", lower: "100", upper: "120", endAt: null }] };
    const next = { ...root, id: "new", lower: "110", upper: "120", endAt: null };
    const merged = mergeIndicatorPage(first, { ...first, imbalanceSegments: [next] }, { from: 0, to: 500 }, domain);
    expect(merged.changed).toBe(true);
    expect(merged.result.imbalanceSegments).toEqual([next]);
  });
  it("clips retained objects to the rendered domain and reports the removal", () => {
    const first = result(pivot, [ray("left", 100, 150), ray("right", 9_900)]);
    const merged = mergeIndicatorPage(first, result(pivot, []), { from: 500, to: 1000 }, { from: 200, to: 9_000 });
    expect(merged.changed).toBe(true);
    expect(merged.result.objects.map((item) => item.id)).toEqual([]);
  });
  it("compares parsed results deeply for renderer identity checks", () => {
    const a = result(pivot, [ray("a", 100)]);
    const b = result(pivot, [ray("a", 100)]);
    expect(sameIndicatorResult(a, b)).toBe(true);
    expect(sameIndicatorResult(a, result(pivot, [ray("a", 101)]))).toBe(false);
  });
});
