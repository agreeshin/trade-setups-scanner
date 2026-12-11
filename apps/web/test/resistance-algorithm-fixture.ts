import type { Algorithm } from "../src/routes/platform-controls";
import type { ParameterField } from "../src/lib/algorithm-parameters";

// Mirrors resistance_search.rs metadata; API exposure is not assumed by these fixtures.
const timeframes = ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"];
const numeric = (key: string, label: string, value: number, min: number, max: number, values: number[], unit = "", decimal = false): ParameterField => ({
  key, pointer: `/${key.replaceAll(".", "/")}`, label, default: value, type: decimal ? "decimal" : "integer", wireType: "number", min, max, step: decimal ? 0.00000001 : 1, unit,
  optimization: { enabledByDefault: ["approachDistancePct", "minScore", "cooldownMinutes"].includes(key), values, maxChoices: 64 },
});
const subset = (key: string, label: string, value: string[], values: string[][]): ParameterField => ({
  key, pointer: `/${key.replaceAll(".", "/")}`, label, default: value, type: "timeframe_set", wireType: "array", unit: "", options: key === "imbalance.timeframes" ? ["15m", "30m", "1h", "2h", "4h", "1d", "1w"] : timeframes.slice(), minItems: 1, maxItems: key === "imbalance.timeframes" ? 7 : 12, uniqueItems: true,
  optimization: { enabledByDefault: false, values, maxChoices: 64 },
});

export const resistanceAlgorithm: Algorithm = {
  studyDirections: ["short"],
  id: "resistance_short", name: "Resistance short", externalName: "Resistance short", description: "SHORT resistance detector", version: "1.0.0", enabled: false,
  params: {
    approachDistancePct: 1, minScore: 3, cooldownMinutes: 5, requireDivergence: true,
    pivot: { leftMinutes: 720, rightMinutes: 720, confirmationMinutes: 60 },
    imbalance: { timeframes: ["1h", "4h", "1d", "1w"], minWidthPercent: 1 },
    divergenceTimeframes: ["1h"], divergence: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 },
  },
  fields: [
    numeric("approachDistancePct", "Distance to resistance", 1, 0.00000001, 10000, [0.5, 1, 2], "%", true),
    numeric("minScore", "Minimum score", 3, 1, 4294967295, [1, 3, 5], "points"),
    numeric("cooldownMinutes", "Cooldown", 5, 0, 10080, [0, 5, 15, 60], "min"),
    { key: "requireDivergence", pointer: "/requireDivergence", label: "Require bearish divergence", default: true, type: "boolean", wireType: "boolean", unit: "", options: [false, true], optimization: { enabledByDefault: true, values: [false, true], maxChoices: 64 } },
    numeric("pivot.leftMinutes", "Pivot left window", 720, 1, 10080, [360, 720, 1440], "min"),
    numeric("pivot.rightMinutes", "Pivot right window", 720, 1, 10080, [360, 720, 1440], "min"),
    numeric("pivot.confirmationMinutes", "Pivot confirmation interval", 60, 1, 1440, [15, 60, 240], "min"),
    subset("imbalance.timeframes", "Imbalance timeframes", ["1h", "4h", "1d", "1w"], [["15m", "2h"], ["1h"], ["1h", "4h", "1d", "1w"]]),
    numeric("imbalance.minWidthPercent", "Minimum imbalance width", 1, 0, 10000, [0.5, 1, 2], "%", true),
    subset("divergenceTimeframes", "Divergence timeframes (ANY)", ["1h"], [["1h"], ["2m", "1M"], ["1h", "4h"]]),
    numeric("divergence.length", "RSI length", 14, 1, 10080, [7, 14, 28], "bars"),
    numeric("divergence.leftBars", "Divergence left window", 3, 1, 256, [2, 3, 5], "bars"),
    numeric("divergence.rightBars", "Divergence right window", 2, 1, 256, [1, 2, 3], "bars"),
    numeric("divergence.maxLag", "Maximum RSI lag", 1, 0, 8, [0, 1, 2], "bars"),
    numeric("divergence.maxDistance", "Maximum anchor distance", 60, 1, 10080, [30, 60, 120], "bars"),
    numeric("divergence.minMultiplicity", "Minimum multiplicity", 2, 1, 32, [1, 2, 3]),
  ],
};
