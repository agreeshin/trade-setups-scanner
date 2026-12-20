import type { ChartTimeframe } from "../src/lib/chart-api";
import type { IndicatorComputation, IndicatorResponse, IndicatorResult, IndicatorScope } from "../src/lib/chart-indicators";
// Node/Playwright fixture stays independent from Vite's import.meta.env/API modules.
const CHART_TIMEFRAMES = ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"] as const;
const SECONDS = { "1m": 60, "2m": 120, "5m": 300, "10m": 600, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400, "1w": 604800 };
function shiftBucket(at: number, timeframe: ChartTimeframe, count: number): number {
  if (timeframe !== "1M") return at + SECONDS[timeframe] * count;
  const date = new Date(at * 1000); return Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + count, 1) / 1000;
}

const baseCatalog = {
  schemaVersion: 1,
  definitions: [
    { id: "pivot-high-ray", version: 1, parameters: [{ name: "leftMinutes", kind: "integer", default: 720, minimum: 1, maximum: 10080 }, { name: "rightMinutes", kind: "integer", default: 720, minimum: 1, maximum: 10080 }],
      input: { timeframe: "1m", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "rays", availability: "implemented", reason: null }, { name: "ray-events", availability: "implemented", reason: null }],
      presentationDefaults: { color: "#ef5350", width: 1, lineStyle: "solid", overbought: null, oversold: null } },
    { id: "rsi-wilder", version: 1, parameters: [{ name: "length", kind: "integer", default: 14, minimum: 1, maximum: 10080 }],
      input: { timeframe: "chart_timeframe", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "rsi", availability: "implemented", reason: null }, { name: "divergences", availability: "unavailable", reason: "not_implemented" }, { name: "bollinger-bands", availability: "unavailable", reason: "not_implemented" }],
      presentationDefaults: { color: "#7e57c2", width: 1, lineStyle: "solid", overbought: "70", oversold: "30" } },
    { id: "rsi-divergence", version: 2, parameters: [
      { name: "length", kind: "integer", default: 14, minimum: 1, maximum: 10080 },
      { name: "leftBars", kind: "integer", default: 3, minimum: 1, maximum: 256 },
      { name: "rightBars", kind: "integer", default: 2, minimum: 1, maximum: 256 },
      { name: "maxLag", kind: "integer", default: 1, minimum: 0, maximum: 8 },
      { name: "maxDistance", kind: "integer", default: 60, minimum: 1, maximum: 10080 },
      { name: "minMultiplicity", kind: "integer", default: 2, minimum: 1, maximum: 32 },
    ], input: { timeframe: "chart_timeframe", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "zones", availability: "implemented", reason: null }],
      presentationDefaults: { color: "#7e57c2", width: 1, lineStyle: "solid", overbought: "70", oversold: "30" } },
    { id: "imbalance", version: 1, parameters: [
      { name: "timeframes", kind: "timeframes", default: ["1h", "4h", "1d", "1w"] },
      { name: "minWidthPercent", kind: "number", default: 1, minimum: 0, maximum: 10000 },
    ], input: { timeframe: "1m", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "imbalance-segments", availability: "implemented", reason: null }],
      presentationDefaults: { color: "#ef4444", width: 2, lineStyle: "dashed", overbought: null, oversold: null } },
    { id: "triangles", version: 1, parameters: [
      { name: "timeframes", kind: "timeframes", default: ["5m", "15m", "30m", "1h", "4h"], choices: CHART_TIMEFRAMES },
      ...["bullish", "bearish", "bullishAscending", "bullishDescending", "bullishSymmetrical", "bearishAscending", "bearishDescending", "bearishSymmetrical"].map((name) => ({ name, kind: "boolean", default: true })),
      { name: "requirePole", kind: "boolean", default: false }, { name: "minPoleRatio", kind: "number", default: 1.5 }, { name: "maxPoleBars", kind: "integer", default: 30 },
      { name: "requirePoleCorrection", kind: "boolean", default: false }, { name: "maxPoleCorrectionPct", kind: "number", default: 50 },
      { name: "requireCounterCandle", kind: "boolean", default: false }, { name: "maxCounterCandlePct", kind: "number", default: 40 },
      { name: "atrPeriod", kind: "integer", default: 14 }, { name: "leftBars", kind: "integer", default: 2 }, { name: "rightBars", kind: "integer", default: 2 },
      { name: "minWaveAtr", kind: "number", default: 0.7 }, { name: "minBars", kind: "integer", default: 8 }, { name: "maxBars", kind: "integer", default: 180 },
      { name: "minHeightAtr", kind: "number", default: 1.5 }, { name: "touchAtr", kind: "number", default: 0.2 }, { name: "minTouches", kind: "integer", default: 5 },
      { name: "minCompressionPct", kind: "number", default: 25 }, { name: "flatPct", kind: "number", default: 10 }, { name: "minInsidePct", kind: "number", default: 90 },
      { name: "gapLeftMinutes", kind: "integer", default: 60 }, { name: "gapRightMinutes", kind: "integer", default: 60 }, { name: "breakoutAtr", kind: "number", default: 0.2 },
      { name: "breakoutBars", kind: "integer", default: 1 }, { name: "requireVolumeFade", kind: "boolean", default: false }, { name: "requireVolumeSpike", kind: "boolean", default: false },
      { name: "volumeMultiplier", kind: "number", default: 1.5 },
      { name: "requireOscillations", kind: "boolean", default: false }, { name: "minTransitions", kind: "integer", default: 3 },
      { name: "minUpperThirdPct", kind: "number", default: 20 }, { name: "minLowerThirdPct", kind: "number", default: 20 },
    ], input: { timeframe: "1m", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "triangles", availability: "implemented", reason: null }],
      presentationDefaults: { color: "#22c55e", width: 2, lineStyle: "solid", overbought: null, oversold: null } },
  ], limits: { maxInstances: 8, maxViewportBuckets: 1000 },
};
const legacy = baseCatalog.definitions.find(d => d.id === "triangles")!;
export const chartIndicatorCatalogFixture = { ...baseCatalog, definitions: [...baseCatalog.definitions,
  ...(["bullish", "bearish"] as const).map(side => ({
    ...structuredClone(legacy), id: `triangles_${side}`, name: side === "bullish" ? "Бычьи треугольники" : "Медвежьи треугольники",
    parameters: structuredClone(legacy.parameters.filter(p => p.name !== side && !p.name.startsWith(side === "bullish" ? "bearish" : "bullish"))),
    presentationDefaults: { ...legacy.presentationDefaults, color: side === "bullish" ? "#22c55e" : "#ef4444" },
  })),
] };
export const geometryCatalog = { ...chartIndicatorCatalogFixture, definitions: chartIndicatorCatalogFixture.definitions.map(d => d.id.startsWith("triangles_") ? {
  ...d, version: 2, parameters: [...d.parameters, ...Object.entries({ multiScale: true, useWicks: true, minAmplitudePct: 60, minWaveTransitions: 2, minQuality: 0 })
    .map(([name, value]) => ({ name, kind: typeof value === "boolean" ? "boolean" : "integer", default: value }))],
} : d) };
export const pivotComputation = { instanceId: "pivot-1", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 720, rightMinutes: 720 } } satisfies IndicatorComputation;
export const rsiComputation = { instanceId: "rsi-1", definitionId: "rsi-wilder", version: 1, params: { length: 14 } } satisfies IndicatorComputation;
export const divergenceComputation = { instanceId: "divergence-1", definitionId: "rsi-divergence", version: 2, params: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 } } satisfies IndicatorComputation;
export const imbalanceComputation = { instanceId: "imbalance-1", definitionId: "imbalance", version: 1, params: { timeframes: ["1h", "4h", "1d", "1w"], minWidthPercent: 1 } } satisfies IndicatorComputation;
export const triangleComputation = { instanceId: "triangle-1", definitionId: "triangles", version: 1, params: { timeframes: ["5m", "15m", "30m", "1h", "4h"], bullish: true, bearish: true, bullishAscending: true, bullishDescending: true, bullishSymmetrical: true, bearishAscending: true, bearishDescending: true, bearishSymmetrical: true, requirePole: false, minPoleRatio: 1.5, maxPoleBars: 30, atrPeriod: 14, leftBars: 2, rightBars: 2, minWaveAtr: 0.7, minBars: 8, maxBars: 180, minHeightAtr: 1.5, touchAtr: 0.2, minTouches: 5, minCompressionPct: 25, flatPct: 10, minInsidePct: 90, gapLeftMinutes: 60, gapRightMinutes: 60, breakoutAtr: 0.2, breakoutBars: 1, requireVolumeFade: false, requireVolumeSpike: false, volumeMultiplier: 1.5,
  requireOscillations: false, minUpperThirdPct: 20, minLowerThirdPct: 20, minTransitions: 3,
  requirePoleCorrection: false, maxPoleCorrectionPct: 50, requireCounterCandle: false, maxCounterCandlePct: 40 } } satisfies IndicatorComputation;
/** Literal server-output fixture. No RSI formula or ray-end detector in browser fixtures. */
export function chartIndicatorResponseFixture(scope: IndicatorScope, instances: readonly IndicatorComputation[]): IndicatorResponse & { status: "complete"; nextCursor: null } {
  return { status: "complete", nextCursor: null, scope, instances: instances.map((instance): IndicatorResult => {
    const result: IndicatorResult = { instance, quality: { status: "ready" }, outputs: [], values: [], objects: [], events: [], zones: [] };
    if (instance.definitionId === "pivot-high-ray") {
      result.outputs = ["rays", "ray-events"].map((name) => ({ name, quality: { status: "ready" } }));
      result.objects = [{ id: "saved-ray-1", anchorAt: scope.from - 120, availableAt: scope.from - 60, price: "115.00000001", endedAt: null, endAvailableAt: null, activeAtFrom: true },
        { id: "saved-ray-2", anchorAt: scope.from + 60, availableAt: scope.from + 180, price: "120.00000002", endedAt: scope.from + 3600, endAvailableAt: scope.from + 3660, activeAtFrom: false }]
        .filter((ray) => ray.anchorAt < scope.to && ray.availableAt <= scope.asOf && (ray.endAvailableAt === null || ray.endAvailableAt <= scope.asOf));
    } else if (instance.definitionId === "rsi-divergence") {
      result.outputs = [{ name: "zones", quality: { status: "ready" } }];
      result.zones = ([{ id: "saved-zone-1", direction: "bearish", startAt: scope.from, endAt: scope.from + 120, throughAt: scope.from + 60, price: "120.12345678", rsi: "75.12345678", multiplicity: 2, endReason: "broken", anchor: { priceAt: scope.from, rsiAt: scope.from, price: "118.12345678", rsi: "80.12345678" } },
        { id: "saved-zone-2", direction: "bullish", startAt: scope.from + 240, endAt: null, throughAt: Math.min(scope.to - 60, scope.asOf), price: "90.12345678", rsi: "30.12345678", multiplicity: 3, endReason: null, anchor: { priceAt: scope.from + 240, rsiAt: scope.from + 240, price: "92.12345678", rsi: "25.12345678" } }] satisfies NonNullable<IndicatorResult["zones"]>)
        .filter((zone) => zone.startAt < scope.to && zone.throughAt <= scope.asOf);
    } else if (instance.definitionId === "triangles" || instance.definitionId === "triangles_bullish" || instance.definitionId === "triangles_bearish") {
      result.outputs = [{ name: "triangles", quality: { status: "ready" } }];
      result.triangles = [{ id: "triangle-a", timeframe: instance.params.timeframes[0]!, kind: "symmetrical", direction: "bullish", state: "active", startAt: scope.from, availableAt: scope.from + 300, endAt: Math.min(scope.from + 900, scope.asOf), upperStart: "120", upperEnd: "110", lowerStart: "90", lowerEnd: "100", touches: [
        { at: scope.from, price: "120", side: "upper" }, { at: scope.from + 120, price: "92", side: "lower" }, { at: scope.from + 240, price: "116", side: "upper" }, { at: scope.from + 300, price: "95", side: "lower" },
      ], compressionPct: 66.67, poleRatio: 1.8, pole: { startAt: scope.from - 600, endAt: scope.from, startPrice: "80", endPrice: "105" }, retestAt: null }];
      if (instance.definitionId === "triangles_bearish") {
        result.triangles[0]!.direction = "bearish";
        result.triangles[0]!.pole!.startPrice = "130";
      }
    } else if (instance.definitionId === "imbalance") {
      result.outputs = [{ name: "imbalance-segments", quality: { status: "ready" } }];
      result.imbalanceSegments = [
        { id: "saved-imbalance-1", timeframe: "1h", direction: "bearish", lower: "110.00000001", upper: "120.00000002", originalLower: "100.00000001", originalUpper: "120.00000002", startAt: scope.from - 60, endAt: null },
        { id: "saved-imbalance-1", timeframe: "1h", direction: "bearish", lower: "100.00000001", upper: "110.00000001", originalLower: "100.00000001", originalUpper: "120.00000002", startAt: scope.from - 60, endAt: scope.from + 60 },
        { id: "saved-imbalance-2", timeframe: "4h", direction: "bullish", lower: "90", upper: "95", originalLower: "90", originalUpper: "95", startAt: scope.from + 60, endAt: null },
      ].filter((segment) => instance.params.timeframes.includes(segment.timeframe as "1h" | "4h") && segment.startAt < scope.to && segment.startAt <= scope.asOf && (segment.endAt === null || segment.endAt <= scope.asOf)) as NonNullable<IndicatorResult["imbalanceSegments"]>;
    } else {
      result.outputs = [{ name: "rsi", quality: { status: "ready" } }, { name: "divergences", quality: { status: "unavailable", reason: "not_implemented" } }, { name: "bollinger-bands", quality: { status: "unavailable", reason: "not_implemented" } }];
      for (let at = scope.from, index = 0; at < scope.to && shiftBucket(at, scope.timeframe, 1) <= scope.asOf; at = shiftBucket(at, scope.timeframe, 1), index += 1) {
        result.values.push({ openAt: at, closeAt: shiftBucket(at, scope.timeframe, 1), availableAt: shiftBucket(at, scope.timeframe, 1), value: index >= 80 && index < 95 ? null : index < 80 ? "20.12345678" : "80.87654321", quality: index === 80 ? { status: "unavailable", reason: "missing_bucket" } : index > 80 && index < 95 ? { status: "warmup", observed: index - 80, required: 15 } : { status: "ready" } });
      }
    }
    return result;
  }) };
}
