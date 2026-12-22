import { describe, expect, it } from "vitest";
import type { Algorithm } from "./platform-controls";
import { ANALYTICS_BASELINE, ANALYTICS_SEARCH_FIELDS, buildContinuousConfig, buildOptimizationSpec, DEFAULT_AXIS, initialDomains, initialScope, parseAxis, type ScopeDraft } from "./optimization-form";
import { initialForecastRecipeDraft } from "../lib/forecast-recipe";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";
import { getParameter, parameterText } from "../lib/algorithm-parameters";
import { restoreDomains } from "./optimization-form";
import { applyOptimizationDraftScope, createOptimizationDraft, restoreOptimizationDraft } from "./optimization-draft";

const algorithm: Algorithm = {
  studyDirections: ["short", "long"],
  id: "unknown", version: "1", enabled: true, name: "Unknown", description: "",
  params: { addedDecimal: "0.25", addedInteger: 2, opaqueFixed: "retained" },
  fields: [
    { key: "addedDecimal", label: "Дробное", type: "decimal", min: 0.1, max: 10, unit: "%", optimization: { enabledByDefault: true, values: ["0.25", "1.5"] } },
    { key: "addedInteger", label: "Целое", type: "integer", min: 1, max: 10, unit: "мин" },
  ],
};
const scope: ScopeDraft = { from: "2026-10-01T00:00", to: "2026-10-02T00:00", symbols: "OLDUSDT", direction: "short", setupMaturity: "0", horizonMinutes: "10080", minClosedPerCell: "1", minSetupsPerDay: "4", tpLevels: DEFAULT_AXIS, slLevels: DEFAULT_AXIS, maxTrials: "256", maxSeconds: "3600", seed: "42" };
const catalog = [{ id: 1, exchange: "bybit", category: "linear", symbol: "OLDUSDT", status: "Delisted" }];

describe("continuous configuration", () => {
  function continuous(overrides: { lookbackDays?: string; minSetupsPerDay?: string; minMeanExpectancy?: string } = {}) {
    return buildContinuousConfig(algorithm, scope, catalog, initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }), {
      lookbackDays: "30", minSetupsPerDay: "0, 0.6, 4, 4.0", minMeanExpectancy: "0.15", adaptiveEnabled: false, ...overrides,
    });
  }
  it("reuses metadata and analytics, sends a separate unique threshold list and never sends dates or maturity", () => {
    const result = continuous();
    expect(result).toMatchObject({ lookbackDays: 30, minSetupsPerDay: [0, 0.6, 4], minMeanExpectancy: 0.15, adaptiveEnabled: false,
      study: { algorithmParams: algorithm.params, algorithmSearch: { addedDecimal: ["0.25", "1.5"] }, analyticsParams: ANALYTICS_BASELINE, direction: "short" },
    });
    for (const field of ["fromUnix", "toUnix", "setupMaturity", "minSetupsPerDay"]) expect(result.study).not.toHaveProperty(field);
    expect(result.study.analyticsSearch).not.toHaveProperty("setupMaturity");
  });
  it.each([{ lookbackDays: "0" }, { lookbackDays: "NaN" }, { minSetupsPerDay: "" }, { minSetupsPerDay: "1,,2" }, { minSetupsPerDay: "-1" }, { minSetupsPerDay: "Infinity" }, { minMeanExpectancy: "NaN" }])("rejects invalid continuous controls %j", (overrides) => {
    expect(() => continuous(overrides)).toThrow();
  });
  it.each(["0.5", "3660"])("accepts the API's fractional and maximum lookback %s", (lookbackDays) => {
    expect(continuous({ lookbackDays }).lookbackDays).toBe(Number(lookbackDays));
  });
  it.each(["3661", "0.0001", "0.33333"])("rejects unsupported or fractional-second windows %s", (lookbackDays) => {
    expect(() => continuous({ lookbackDays })).toThrow("Последние N дней");
  });
  it("matches the canonical 64-slot limit without changing algorithm search-domain limits", () => {
    expect(continuous({ minSetupsPerDay: Array.from({ length: 64 }, (_, index) => String(index)).join(",") }).minSetupsPerDay).toHaveLength(64);
    expect(() => continuous({ minSetupsPerDay: Array.from({ length: 65 }, (_, index) => String(index)).join(",") })).toThrow("64");
  });
});
function build(overrides: Partial<ScopeDraft> = {}, mutate?: (domains: ReturnType<typeof initialDomains>) => void) {
  const params = initialDomains(algorithm.fields, algorithm.params);
  mutate?.(params);
  return buildOptimizationSpec(algorithm, { ...scope, ...overrides }, catalog, params, initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }));
}

it.each(["7", "14", "30", "linear"] as const)("plumbs fixed forecast %s into both study kinds, never search domains", (trendBendDays) => {
  const selected = { trendMode: "forecast" as const, trendBendDays };
  const manual = build(selected);
  const continuous = buildContinuousConfig(algorithm, { ...scope, ...selected }, catalog,
    initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }),
    { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false });
  for (const result of [manual, continuous.study]) {
    expect(result).toMatchObject(selected);
    expect(result.analyticsSearch).not.toHaveProperty("trendMode");
    expect(result.algorithmSearch).not.toHaveProperty("trendBendDays");
  }
});
it("defaults legacy form scopes to mean/linear and retains an inactive bend without changing the objective", () => {
  expect(build()).toMatchObject({ trendMode: "mean", trendBendDays: "linear" });
  expect(build({ trendBendDays: "7" })).toMatchObject({ trendMode: "mean", trendBendDays: "7" });
});

it.each(["forecast", "blend"] as const)("sends one explicit probability recipe for %s in manual and continuous, never as a search coordinate", (trendMode) => {
  const selected = { trendMode, forecast: { method: "decayed_probability", version: 1, halfLifeDays: "28", kappa: "5", priorPolicy: "gross_break_even" } } as const;
  const continuous = buildContinuousConfig(algorithm, { ...scope, ...selected }, catalog,
    initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }),
    { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false });
  for (const result of [build(selected), continuous.study]) {
    expect(result.forecast).toEqual({ method: "decayed_probability", version: 1, halfLifeDays: 28, kappa: 5, priorPolicy: "gross_break_even" });
    for (const key of ["forecast", "halfLifeDays", "kappa", "priorPolicy", "trendBlendLambda"]) {
      expect(result.algorithmSearch).not.toHaveProperty(key);
      expect(result.analyticsSearch).not.toHaveProperty(key);
      expect(result.algorithmParams).not.toHaveProperty(key);
      expect(result.analyticsParams).not.toHaveProperty(key);
    }
  }
});
it("persists a new explicit mean recipe without upgrading legacy scopes or requiring a forecast score", () => {
  const draft = initialForecastRecipeDraft();
  if (draft.method !== "decayed_probability") throw new Error("Expected probability baseline");
  expect(build({ ...initialScope(), ...scope })).toMatchObject({ trendMode: "mean", forecast: { method: "decayed_probability", version: 1, halfLifeDays: 14, kappa: 10, priorPolicy: "gross_break_even" } });
  expect(build()).not.toHaveProperty("forecast");
  expect(() => build({ forecast: { ...draft, halfLifeDays: "", kappa: "0" } })).toThrow("Память модели H");
  expect(build({ trendMode: "forecast" })).not.toHaveProperty("forecast");
  expect(build({ trendMode: "blend" })).not.toHaveProperty("forecast");
  expect(() => build({ trendMode: "forecast", forecast: { ...draft, halfLifeDays: "0" } })).toThrow("Память модели H");
});
it("uses the explicit trend recipe bend as the authoritative fixed setting", () => {
  expect(build({ trendMode: "forecast", trendBendDays: "7", forecast: { method: "trend", version: 1, bendDays: "30" } }))
    .toMatchObject({ trendBendDays: "30", forecast: { method: "trend", version: 1, bendDays: "30" } });
});

it.each(["mean", "forecast", "blend"] as const)("rejects unsupported sum-R studies even in %s instead of coercing them to legacy trend", (trendMode) => {
  const selected = { trendMode, forecast: { method: "trend_sum_r", version: 1, bendDays: "linear" } } as const;
  expect(() => build(selected)).toThrow("не для исследований");
  expect(() => buildContinuousConfig(algorithm, { ...scope, ...selected }, catalog,
    initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }),
    { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false })).toThrow("не для исследований");
});

it("uses the same fixed blend lambda and forward gate for manual and continuous specs", () => {
  const selected = { trendMode: "blend" as const, trendBlendLambda: "0.6", minForecastExpectancy: "0.2" };
  const continuous = buildContinuousConfig(algorithm, { ...scope, ...selected }, catalog,
    initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }),
    { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false });
  for (const result of [build(selected), continuous.study]) {
    expect(result).toMatchObject({ trendMode: "blend", trendBlendLambda: 0.6, minForecastExpectancy: 0.2 });
    expect(result.algorithmSearch).not.toHaveProperty("trendBlendLambda");
    expect(result.analyticsSearch).not.toHaveProperty("minForecastExpectancy");
  }
  expect(build({ trendMode: "blend" })).toMatchObject({ trendBlendLambda: 0.7, minForecastExpectancy: 0 });
  expect(build({ trendMode: "forecast" })).not.toHaveProperty("trendBlendLambda");
});
it.each(["0", "1", "0.705", "NaN", "Infinity"])("rejects unsupported blend lambda %s", (trendBlendLambda) => {
  expect(() => build({ trendMode: "blend", trendBlendLambda })).toThrow("Доля прогноза");
});
it.each(["-0.1", "100.1", "NaN", "Infinity", ""])("rejects invalid forward gate %s", (minForecastExpectancy) => {
  expect(() => build({ minForecastExpectancy })).toThrow("Минимальный прогноз");
});

it("keeps full baseline, typed dynamic defaults and independent axes", () => {
  expect(build({ tpLevels: "25, 100", slLevels: "0.1, 0.5" })).toMatchObject({
    algorithmParams: algorithm.params, algorithmSearch: { addedDecimal: ["0.25", "1.5"] },
    analyticsParams: ANALYTICS_BASELINE,
    analyticsSearch: { clusterEnabled: [false, true], clusterGapMinutes: [240, 480], timeShiftMinutes: [0, 5], priceChangePct: [null, 0, 1] },
    tpLevels: [25, 100], slLevels: [0.1, 0.5],
    setupMaturity: 0, horizonMinutes: 10080, minSetupsPerDay: 4, maxTrials: 256, maxSeconds: 3600,
  });
});
it("accepts the ninety-day trade horizon in manual and continuous study specs", () => {
  expect(build({ horizonMinutes: "129600" }).horizonMinutes).toBe(129600);
  expect(buildContinuousConfig(algorithm, { ...scope, horizonMinutes: "129600" }, catalog,
    initialDomains(algorithm.fields, algorithm.params), initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }),
    { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false }).study.horizonMinutes).toBe(129600);
});
describe("fixed setup frequency gate", () => {
  it.each(["4", "0.6", "2.25", "0"])("sends %s as a number only in fixed scope", (raw) => {
    const result = build({ minSetupsPerDay: raw });
    expect(result.minSetupsPerDay).toBe(Number(raw));
    expect(result.algorithmSearch).not.toHaveProperty("minSetupsPerDay");
    expect(result.analyticsSearch).not.toHaveProperty("minSetupsPerDay");
    expect(result.algorithmParams).not.toHaveProperty("minSetupsPerDay");
    expect(result.analyticsParams).not.toHaveProperty("minSetupsPerDay");
  });
  it.each(["", " ", "NaN", "Infinity", "-Infinity", "-0.1", "0,6", "0x10", "1e2", "9".repeat(310)])("rejects invalid point-decimal threshold %s", (minSetupsPerDay) => {
    expect(() => build({ minSetupsPerDay })).toThrow("Минимум сетапов в день");
  });
});
it("preserves distinct exact decimal thresholds instead of deduplicating through floating point", () => {
  const result = build({}, (drafts) => { drafts.addedDecimal!.values = "1.00000000000000001, 1, 1.00000000000000001"; });
  expect(result.algorithmSearch.addedDecimal).toEqual(["1.00000000000000001", "1"]);
});
it("edits isolated fixed baseline values without requiring algorithm settings writes", () => {
  const result = build({}, (drafts) => { drafts.addedDecimal!.search = false; drafts.addedDecimal!.baseline = "3.75"; drafts.addedInteger!.baseline = "7"; });
  expect(result.algorithmParams).toEqual({ addedDecimal: "3.75", addedInteger: 7, opaqueFixed: "retained" });
  expect(result.algorithmSearch).toEqual({});
  expect(algorithm.params.addedDecimal).toBe("0.25");
});
describe("bounded finite inputs", () => {
  it.each(["", "NaN", "Infinity", "-Infinity", "11", "null", "1,,2"])("rejects invalid decimal candidates %s", (values) => {
    expect(() => build({}, (drafts) => { drafts.addedDecimal!.values = values; })).toThrow();
  });
  it("rejects fractional integer candidates and excessive domains", () => {
    expect(() => build({}, (drafts) => { drafts.addedInteger!.search = true; drafts.addedInteger!.values = "1.5"; })).toThrow("Целое");
    expect(() => build({}, (drafts) => { drafts.addedDecimal!.values = Array.from({ length: 257 }, () => "1").join(","); })).toThrow("256");
  });
  it.each([
    { maxTrials: "4097" }, { maxTrials: "0" }, { maxTrials: "1.5" }, { maxSeconds: "86401" },
    { maxSeconds: "0" }, { minClosedPerCell: "0" }, { horizonMinutes: "0" }, { horizonMinutes: "129601" }, { seed: "NaN" },
    { setupMaturity: "0.15" }, { from: "2026-02-30T00:00" }, { to: scope.from }, { symbols: "" }, { symbols: "MISSING" },
  ])("rejects invalid fixed scope %j", (overrides) => { expect(() => build(overrides)).toThrow(); });
  it("validates SL identically to TP and limits each axis to 64 unique levels", () => {
    expect(() => build({ slLevels: "0" })).toThrow("SL");
    expect(() => parseAxis(Array.from({ length: 65 }, (_, i) => String(i + 1)).join(","), "SL")).toThrow("64");
    expect(() => parseAxis("4, 4.0", "SL")).toThrow("уникальных");
  });
});

describe("resistance metadata and shared draft", () => {
  function domains() {
    const result = initialDomains(resistanceAlgorithm.fields, resistanceAlgorithm.params);
    for (const descriptor of resistanceAlgorithm.fields) result[descriptor.key]!.search = true;
    result.requireDivergence!.baseline = "false";
    return result;
  }
  const analytics = () => initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE });
  it("submits all16 nested effective leaves and native dotted domains identically in manual and continuous", () => {
    const values = domains();
    values["pivot.leftMinutes"]!.baseline = "1440";
    values["imbalance.timeframes"]!.baseline = '["2h","15m"]';
    values.divergenceTimeframes!.baseline = '["1M","2m"]';
    const manual = buildOptimizationSpec(resistanceAlgorithm, scope, catalog, values, analytics());
    const continuous = buildContinuousConfig(resistanceAlgorithm, scope, catalog, values, analytics(), { lookbackDays: "30", minSetupsPerDay: "0,4", minMeanExpectancy: "0.15", adaptiveEnabled: false });
    expect(manual.algorithmParams).toEqual({ ...resistanceAlgorithm.params, requireDivergence: false,
      pivot: { leftMinutes: 1440, rightMinutes: 720, confirmationMinutes: 60 },
      imbalance: { timeframes: ["15m", "2h"], minWidthPercent: 1 }, divergenceTimeframes: ["2m", "1M"] });
    expect(continuous.study.algorithmParams).toEqual(manual.algorithmParams);
    expect(continuous.study.algorithmSearch).toEqual(manual.algorithmSearch);
    expect(Object.keys(manual.algorithmSearch)).toHaveLength(16);
    for (const descriptor of resistanceAlgorithm.fields) expect(manual.algorithmSearch[descriptor.key]).toEqual(descriptor.optimization!.values);
    expect(manual.algorithmSearch.requireDivergence).toEqual([false, true]);
    expect(manual.algorithmSearch["imbalance.timeframes"]).toEqual([["15m", "2h"], ["1h"], ["1h", "4h", "1d", "1w"]]);
    expect(Object.hasOwn(manual.algorithmParams, "pivot.leftMinutes")).toBe(false);
    expect(manual.algorithmParams).not.toHaveProperty("maxGapPercent");
    expect(manual.analyticsSearch.priceChangePct).toEqual([null, 0, 1]);
    expect(continuous.minSetupsPerDay).toEqual([0, 4]);
    expect(continuous.study).not.toHaveProperty("minSetupsPerDay");
    expect(JSON.stringify(manual)).toContain('"requireDivergence":false');
    expect(resistanceAlgorithm.params.requireDivergence).toBe(true);
  });
  it("does not materialize the product or cap it at64 while all16 fields remain independently editable", () => {
    const values = domains();
    values.minScore!.values = Array.from({ length: 64 }, (_, index) => String(index + 1)).join(",");
    const result = buildOptimizationSpec(resistanceAlgorithm, scope, catalog, values, analytics());
    expect(result.algorithmSearch.minScore).toHaveLength(64);
    expect(Object.values(result.algorithmSearch).flat()).toHaveLength(109);
    expect(result).not.toHaveProperty("candidates");
  });
  it("roundtrips native saved config and v1 shared drafts without losing false, subsets or dormant divergence domains", () => {
    const values = domains();
    const result = buildOptimizationSpec(resistanceAlgorithm, scope, catalog, values, analytics());
    const restoredValues = restoreDomains(resistanceAlgorithm.fields, result.algorithmParams, result.algorithmSearch);
    for (const descriptor of resistanceAlgorithm.fields) expect(restoredValues[descriptor.key]!.baseline).toBe(parameterText(getParameter(result.algorithmParams, descriptor)));
    const draft = createOptimizationDraft({ ...scope, direction: "long" }, restoredValues, analytics(), null, { manual: { from: scope.from, to: scope.to, setupMaturity: "0.5", minSetupsPerDay: "0.6" } });
    const restored = restoreOptimizationDraft(JSON.parse(JSON.stringify(draft)), resistanceAlgorithm.fields, ANALYTICS_SEARCH_FIELDS, scope, values, analytics())!;
    expect(restored.version).toBe(1);
    expect(restored.shared.algorithmDomains).toEqual(restoredValues);
    expect(restored.shared.algorithmDomains["divergence.length"]!.search).toBe(true);
    expect(JSON.parse(restored.shared.algorithmDomains.divergenceTimeframes!.values)).toEqual([["1h"], ["2m", "1M"], ["1h", "4h"]]);
    expect(applyOptimizationDraftScope(scope, restored, "continuous", resistanceAlgorithm.studyDirections)).toMatchObject({ direction: "short", setupMaturity: "0" });
    expect(applyOptimizationDraftScope(scope, restored, "manual", resistanceAlgorithm.studyDirections)).toMatchObject({ direction: "short", minSetupsPerDay: "0.6" });
    expect(applyOptimizationDraftScope(scope, restored, "manual", algorithm.studyDirections)).toMatchObject({ direction: "long", minSetupsPerDay: "0.6" });
  });
  it("rejects LONG in both builders without adding an algorithm allowlist or locking older algorithms", () => {
    expect(() => buildOptimizationSpec(resistanceAlgorithm, { ...scope, direction: "long" }, catalog, domains(), analytics())).toThrow("только SHORT");
    expect(() => buildContinuousConfig(resistanceAlgorithm, { ...scope, direction: "long" }, catalog, domains(), analytics(), { lookbackDays: "30", minSetupsPerDay: "4", minMeanExpectancy: "0.15", adaptiveEnabled: false })).toThrow("только SHORT");
    expect(build({ direction: "long" }).direction).toBe("long");
  });
});
