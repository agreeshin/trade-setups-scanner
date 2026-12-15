import { expect, it } from "vitest";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";
import { algorithmParameterDisplayLabel, algorithmParameterLabel, formatParameter, getParameter, groupIndicatorParameters, parameterChoicesText, parameterText, parseParameter, parseParameterChoices, setParameter, unlistedParameters, type ParameterField } from "./algorithm-parameters";

const field = (key: string): ParameterField => resistanceAlgorithm.fields.find((item) => item.key === key)!;
it("groups child indicators and shares exact chart labels without changing parameter keys", () => {
  const { ungrouped, groups } = groupIndicatorParameters(resistanceAlgorithm.fields);
  expect(ungrouped.map((item) => item.key)).toEqual(["approachDistancePct", "minScore", "cooldownMinutes"]);
  expect(groups.map((group) => [group.title, group.fields.map((item) => item.key)])).toEqual([
    ["Экстремум", ["pivot.leftMinutes", "pivot.rightMinutes", "pivot.confirmationMinutes"]],
    ["Имбаланс", ["imbalance.timeframes", "imbalance.minWidthPercent"]],
    ["RSI-дивергенция", ["requireDivergence", "divergenceTimeframes", "divergence.length", "divergence.leftBars", "divergence.rightBars", "divergence.maxLag", "divergence.maxDistance", "divergence.minMultiplicity"]],
  ]);
  expect(groups.flatMap((group) => group.fields.map(algorithmParameterLabel))).toEqual([
    "Слева, минут", "Справа, минут", "Таймфрейм экстремумов", "Исходные периоды зон", "Минимальная ширина, %",
    "Требовать медвежью RSI-дивергенцию", "Периоды RSI-дивергенции (ANY)", "Период RSI", "Слева, свечей", "Справа, свечей", "Допуск, свечей", "Макс. расстояние, свечей", "Мин. кратность",
  ]);
  expect(algorithmParameterDisplayLabel(field("pivot.leftMinutes"))).toBe("Слева, минут");
  expect(algorithmParameterDisplayLabel(field("cooldownMinutes"))).toBe("Cooldown (min)");
});
it("reads all16 real nested leaves and preserves saved objects when assigning through pointers", () => {
  expect(resistanceAlgorithm.fields).toHaveLength(16);
  for (const descriptor of resistanceAlgorithm.fields) expect(getParameter(resistanceAlgorithm.params, descriptor)).toEqual(descriptor.default);
  const updated = setParameter(resistanceAlgorithm.params, field("pivot.leftMinutes"), 1440);
  expect(updated.pivot).toEqual({ leftMinutes: 1440, rightMinutes: 720, confirmationMinutes: 60 });
  expect(updated.imbalance).toBe(resistanceAlgorithm.params.imbalance);
  expect(Object.hasOwn(updated, "pivot.leftMinutes")).toBe(false);
  expect(getParameter(resistanceAlgorithm.params, field("pivot.leftMinutes"))).toBe(720);
  expect(unlistedParameters(resistanceAlgorithm.params, resistanceAlgorithm.fields)).toEqual([]);
});
it("uses metadata pointers rather than interpreting dotted search keys as parameter paths", () => {
  const descriptor = { ...field("pivot.leftMinutes"), key: "other.search.key" };
  expect(getParameter(resistanceAlgorithm.params, descriptor)).toBe(720);
  expect(setParameter(resistanceAlgorithm.params, descriptor, 360).pivot).toMatchObject({ leftMinutes: 360 });
  const legacy = { ...descriptor }; delete legacy.pointer;
  expect(setParameter({}, legacy, 7)).toEqual({ "other.search.key": 7 });
  expect(() => setParameter({}, { ...descriptor, pointer: "/__proto__/polluted" }, 1)).toThrow("Invalid parameter path");
});
it("preserves false, zero and supplied defaults, never treating them as missing", () => {
  expect(getParameter({ requireDivergence: false }, field("requireDivergence"))).toBe(false);
  expect(getParameter({ cooldownMinutes: 0 }, field("cooldownMinutes"))).toBe(0);
  expect(getParameter({}, field("requireDivergence"))).toBe(true);
  expect(parseParameter(field("requireDivergence"), "false")).toBe(false);
  expect(parseParameterChoices(field("requireDivergence"), "false, true")).toEqual([false, true]);
});
it("emits numeric JSON for resistance decimals while retaining exact legacy decimal strings", () => {
  const decimal = field("approachDistancePct");
  expect(parseParameter(decimal, "1.00000001")).toBe(1.00000001);
  expect(parseParameter(decimal, "1e-8")).toBe(0.00000001);
  expect(parseParameter(decimal, "1000e-9")).toBe(0.000001);
  expect(parseParameter(decimal, "10000.00000000")).toBe(10000);
  const legacy = { ...decimal }; delete legacy.wireType; delete legacy.step;
  expect(parseParameter(legacy, "1.00000000000000001")).toBe("1.00000000000000001");
  for (const raw of ["1.000000001", "1.00000000000000001", "0.000000001", "0x10", "Infinity", "", "10000.00000001"]) expect(() => parseParameter(decimal, raw)).toThrow();
});
it("validates each native TF subset against its own producer options and canonicalizes order", () => {
  const imbalance = field("imbalance.timeframes");
  const divergence = field("divergenceTimeframes");
  expect(imbalance.options).toHaveLength(7); expect(divergence.options).toHaveLength(12);
  expect(parseParameterChoices(imbalance, '[["2h","15m"],["1w"]]')).toEqual([["15m", "2h"], ["1w"]]);
  expect(parseParameter(divergence, '["1M","2m"]')).toEqual(["2m", "1M"]);
  expect(parseParameterChoices(imbalance, '[["4h","1h"],["1h","4h"]]')).toEqual([["1h", "4h"]]);
  for (const raw of ['[]', '["1m"]', '["1h","1h"]', '["1M"]', '[true]', '"1h"']) expect(() => parseParameter(imbalance, raw)).toThrow();
  for (const raw of ['[]', '["1h","4h"]', '[["1h"],[]]']) expect(() => parseParameterChoices(imbalance, raw)).toThrow();
});
it("keeps each ordered triangle timeframe list as one distinct choice", () => {
  const choices = [["15m", "1h"], ["1h", "15m"]];
  const frames: ParameterField = {
    key: "timeframes", pointer: "/timeframes", label: "Таймфреймы в порядке приоритета", unit: "", type: "timeframe_list", wireType: "array",
    options: ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"],
    ordered: true, uniqueItems: true, minItems: 1, maxItems: 12, optimization: { enabledByDefault: false, values: choices, maxChoices: 64 },
  };
  for (const list of choices) {
    const saved = setParameter({}, frames, parseParameter(frames, parameterText(list)));
    expect(getParameter(saved, frames)).toEqual(list);
  }
  expect(parseParameterChoices(frames, parameterChoicesText(frames, choices))).toEqual(choices);
  for (const raw of ['[]', '["1m","1m"]', '["10h"]', '[1]', 'null', 'broken']) expect(() => parseParameter(frames, raw)).toThrow();
  for (const raw of ['[]', '["1m"]', '[["1h"],[]]', '[["1m"],["1m"]]']) expect(() => parseParameterChoices(frames, raw)).toThrow();
  expect(() => parseParameterChoices(frames, JSON.stringify(Array(65).fill(["1h"])))).toThrow("64");
});
it("round-trips signal mode wire strings, not labels or numeric coercions", () => {
  const modes = ["recognition", "breakout", "retest"];
  const mode: ParameterField = {
    key: "signalMode", pointer: "/signalMode", label: "Режим выдачи сигнала", unit: "", type: "enum", wireType: "string",
    options: modes, optionLabels: ["Распознавание", "Подтверждённый пробой", "Ретест"], default: "recognition",
    optimization: { enabledByDefault: false, values: modes, maxChoices: 64 },
  };
  expect(getParameter({}, mode)).toBe("recognition");
  for (const value of modes) expect(parseParameter(mode, parameterText(value))).toBe(value);
  expect(parseParameterChoices(mode, parameterChoicesText(mode, modes))).toEqual(modes);
  for (const raw of ["", "Ретест", "1", "RETEST", "unknown"]) expect(() => parseParameter(mode, raw)).toThrow();
  for (const raw of ["retest, retest", "breakout,", "recognition, other"]) expect(() => parseParameterChoices(mode, raw)).toThrow();
});
it("preserves nullable analytics choices", () => {
  const price: ParameterField = { key: "priceChangePct", label: "Цена", unit: "%", type: "nullable", min: -100, max: 1000 };
  expect(parseParameterChoices(price, "null, 0, -1.5", false)).toEqual([null, 0, -1.5]);
});
it("applies producer per-axis budgets without limiting the product to64", () => {
  expect(parseParameterChoices(field("minScore"), Array.from({ length: 64 }, (_, index) => String(index + 1)).join(","))).toHaveLength(64);
  expect(() => parseParameterChoices(field("minScore"), Array.from({ length: 65 }, (_, index) => String(index + 1)).join(","))).toThrow("64");
  expect(() => parseParameterChoices(field("minScore"), "1".repeat(8193))).toThrow("домен слишком длинный");
});
it("formats nested snapshots and booleans as bounded text, not React objects or hidden false", () => {
  expect(parameterText(["2m", "1M"])).toBe('["2m","1M"]');
  expect(formatParameter({ leftMinutes: 720, enabled: false })).toBe('{"leftMinutes":720,"enabled":false}');
  expect(formatParameter(false)).toBe("false");
  expect(formatParameter("x".repeat(3000))).toHaveLength(2063);
});
