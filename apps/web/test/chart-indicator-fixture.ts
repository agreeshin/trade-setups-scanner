import type { ChartTimeframe } from "../src/lib/chart-api";
import type { IndicatorComputation, IndicatorResponse, IndicatorResult, IndicatorScope } from "../src/lib/chart-indicators";
// Node/Playwright fixture stays independent from Vite's import.meta.env/API modules.
const CHART_TIMEFRAMES = ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"] as const;
const SECONDS = { "1m": 60, "2m": 120, "5m": 300, "10m": 600, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400, "1w": 604800 };
function shiftBucket(at: number, timeframe: ChartTimeframe, count: number): number {
  if (timeframe !== "1M") return at + SECONDS[timeframe] * count;
  const date = new Date(at * 1000); return Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + count, 1) / 1000;
}

export const chartIndicatorCatalogFixture = {
  schemaVersion: 1,
  definitions: [
    { id: "pivot-high-ray", version: 1, parameters: [{ name: "leftMinutes", kind: "integer", default: 720, minimum: 1, maximum: 10080 }, { name: "rightMinutes", kind: "integer", default: 720, minimum: 1, maximum: 10080 }],
      input: { timeframe: "1m", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "rays", availability: "implemented", reason: null }, { name: "ray-events", availability: "implemented", reason: null }],
      presentationDefaults: { color: "#ef5350", width: 1, lineStyle: "solid", overbought: null, oversold: null } },
    { id: "rsi-wilder", version: 1, parameters: [{ name: "length", kind: "integer", default: 14, minimum: 1, maximum: 10080 }],
      input: { timeframe: "chart_timeframe", chartTimeframes: CHART_TIMEFRAMES }, outputs: [{ name: "rsi", availability: "implemented", reason: null }, { name: "divergences", availability: "unavailable", reason: "not_implemented" }, { name: "bollinger-bands", availability: "unavailable", reason: "not_implemented" }],
      presentationDefaults: { color: "#7e57c2", width: 1, lineStyle: "solid", overbought: "70", oversold: "30" } },
  ], limits: { maxInstances: 8, maxViewportBuckets: 1000 },
};
export const pivotComputation = { instanceId: "pivot-1", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 720, rightMinutes: 720 } } satisfies IndicatorComputation;
export const rsiComputation = { instanceId: "rsi-1", definitionId: "rsi-wilder", version: 1, params: { length: 14 } } satisfies IndicatorComputation;
/** Literal server-output fixture. No RSI formula or ray-end detector in browser fixtures. */
export function chartIndicatorResponseFixture(scope: IndicatorScope, instances: readonly IndicatorComputation[]): IndicatorResponse & { status: "complete"; nextCursor: null } {
  return { status: "complete", nextCursor: null, scope, instances: instances.map((instance): IndicatorResult => {
    const result: IndicatorResult = { instance, quality: { status: "ready" }, outputs: [], values: [], objects: [], events: [] };
    if (instance.definitionId === "pivot-high-ray") {
      result.outputs = ["rays", "ray-events"].map((name) => ({ name, quality: { status: "ready" } }));
      result.objects = [{ id: "saved-ray-1", anchorAt: scope.from - 120, availableAt: scope.from - 60, price: "115.00000001", endedAt: null, endAvailableAt: null, activeAtFrom: true },
        { id: "saved-ray-2", anchorAt: scope.from + 60, availableAt: scope.from + 180, price: "120.00000002", endedAt: scope.from + 3600, endAvailableAt: scope.from + 3660, activeAtFrom: false }]
        .filter((ray) => ray.anchorAt < scope.to && ray.availableAt <= scope.asOf && (ray.endAvailableAt === null || ray.endAvailableAt <= scope.asOf));
    } else {
      result.outputs = [{ name: "rsi", quality: { status: "ready" } }, { name: "divergences", quality: { status: "unavailable", reason: "not_implemented" } }, { name: "bollinger-bands", quality: { status: "unavailable", reason: "not_implemented" } }];
      for (let at = scope.from, index = 0; at < scope.to && shiftBucket(at, scope.timeframe, 1) <= scope.asOf; at = shiftBucket(at, scope.timeframe, 1), index += 1) {
        result.values.push({ openAt: at, closeAt: shiftBucket(at, scope.timeframe, 1), availableAt: shiftBucket(at, scope.timeframe, 1), value: index >= 80 && index < 95 ? null : index < 80 ? "20.12345678" : "80.87654321", quality: index === 80 ? { status: "unavailable", reason: "missing_bucket" } : index > 80 && index < 95 ? { status: "warmup", observed: index - 80, required: 15 } : { status: "ready" } });
      }
    }
    return result;
  }) };
}
