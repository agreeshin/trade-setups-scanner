import { useState } from "react";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";
import { chartIndicatorCatalogFixture, geometryCatalog } from "../../test/chart-indicator-fixture";
import { createChartIndicator, parseIndicatorCatalog, triangleBooleanKeys, TRIANGLE_NUMBER_KEYS, type ChartIndicator } from "../lib/chart-indicators";
import { ChartIndicatorsDialog } from "./chart-indicators-dialog";
import { parseChartWorkspace } from "../lib/chart-workspace";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });
function Harness({ initial = [] }: { initial?: ChartIndicator[] }) {
  const [settings, setSettings] = useState<ChartIndicator[]>(initial);
  return <><output data-testid="settings">{JSON.stringify(settings)}</output><ChartIndicatorsDialog indicators={settings} onChange={setSettings} timeframe="5m" /></>;
}
const settings = () => JSON.parse(screen.getByTestId("settings").textContent) as ChartIndicator[];
async function open(initial: ChartIndicator[] = [], geometry = false) {
  const v1 = { ...chartIndicatorCatalogFixture, definitions: chartIndicatorCatalogFixture.definitions.filter(d => d.id !== "triangles") };
  const v2 = geometry ? { ...geometryCatalog, definitions: geometryCatalog.definitions.filter(d => d.id !== "triangles") } : v1;
  const fetch = vi.fn((url: string) => Promise.resolve(new Response(JSON.stringify(url.includes("triangleVersion=2") ? v2 : v1)))); vi.stubGlobal("fetch", fetch);
  const user = userEvent.setup(); render(<Harness initial={initial} />); await user.click(screen.getByRole("button", { name: "Индикаторы" }));
  await screen.findByRole("button", { name: "Добавить RSI" }); return { user, fetch, dialog: screen.getByRole("dialog", { name: "Индикаторы" }) };
}
it("adds independent instances, validates final settings, hides without losing them, and removes only the addressed instance", async () => {
  const { user, fetch, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить RSI" })); await user.click(within(dialog).getByRole("button", { name: "Добавить RSI" }));
  const firstId = settings()[0]!.computation.instanceId; expect(firstId).not.toBe(settings()[1]!.computation.instanceId);
  const first = within(dialog).getByRole("region", { name: "RSI 1" });
  await user.clear(within(first).getByLabelText("Период RSI")); await user.type(within(first).getByLabelText("Период RSI"), "28");
  await user.clear(within(first).getByLabelText("Цвет линии")); await user.type(within(first).getByLabelText("Цвет линии"), "#abc");
  await user.clear(within(first).getByLabelText("Толщина, px")); await user.type(within(first).getByLabelText("Толщина, px"), "5");
  await user.click(within(first).getByRole("button", { name: "Применить RSI 1" }));
  expect(settings()[0]).toMatchObject({ computation: { instanceId: firstId, params: { length: 28 } }, presentation: { color: "#abc", width: 5 } });
  expect(settings()[1]!.computation.params).toEqual({ length: 14 });
  await user.clear(within(first).getByLabelText("Перепроданность")); await user.type(within(first).getByLabelText("Перепроданность"), "80"); await user.click(within(first).getByRole("button", { name: "Применить RSI 1" }));
  expect(within(first).getByRole("alert")).toHaveTextContent("0 ≤"); expect(settings()[0]!.presentation.oversold).toBe(30);
  await user.click(within(first).getByRole("button", { name: "Скрыть RSI 1" })); expect(settings()[0]!.visible).toBe(false);
  await user.click(within(first).getByRole("button", { name: "Показать RSI 1" })); expect(settings()[0]!.computation.instanceId).toBe(firstId); expect(settings()[0]!.presentation.width).toBe(5);
  expect(within(first).getAllByRole("checkbox")).toHaveLength(3); for (const control of within(first).getAllByRole("checkbox")) expect(control).toBeDisabled();
  await user.click(within(first).getByRole("button", { name: "Удалить RSI 1" })); expect(settings()).toHaveLength(1); expect(settings()[0]!.computation.instanceId).not.toBe(firstId);
  expect(fetch).toHaveBeenCalledTimes(2); expect(fetch).toHaveBeenCalledWith("/v1/chart/indicators?triangleVersion=1", expect.anything()); expect(fetch).toHaveBeenCalledWith("/v1/chart/indicators?triangleVersion=2", expect.anything());
});
it("adds bullish and bearish v1/v2 triangle instances independently", async () => {
  const { user, dialog } = await open([], true);
  const ui = within(dialog);
  for (const [side, id] of [["Бычьи", "triangles_bullish"], ["Медвежьи", "triangles_bearish"]] as const) {
    await user.click(ui.getByRole("button", { name: `Добавить ${side} треугольники v1` }));
    await user.click(ui.getByRole("button", { name: `Добавить ${side} треугольники v2` }));
    expect(settings().filter(i => i.computation.definitionId === id).map(i => i.computation.version)).toEqual([1, 2]);
  }
  expect(settings()[0]!.computation.params).not.toHaveProperty("multiScale");
  expect(settings()[1]!.computation.params).toMatchObject({ multiScale: true, minAmplitudePct: 60, minQuality: 0 });
  expect(settings()[3]!.computation.params).toMatchObject({ multiScale: true, useWicks: true });
});
it("bounds the page-owned instance list at the catalog limit and explains absent optional outputs", async () => {
  const { user, dialog } = await open();
  for (let index = 0; index < 8; index += 1) await user.click(within(dialog).getByRole("button", { name: "Добавить RSI" }));
  expect(settings()).toHaveLength(8); expect(within(dialog).getByRole("button", { name: "Добавить RSI" })).toBeDisabled(); expect(within(dialog).getByRole("button", { name: "Добавить Экстремум" })).toBeDisabled();
  expect(within(dialog).getByText("Лимит 8 экземпляров, включая скрытые.")).toBeVisible(); expect(within(dialog).getAllByText(/Сервер ещё не реализует эти выходы/)).toHaveLength(8);
});
it("adds RSI-divergence with exact v1 defaults and display-only zone styling", async () => {
  const { user, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить RSI-дивергенция" }));
  expect(settings()).toHaveLength(1);
  expect(settings()[0]!.computation).toMatchObject({ definitionId: "rsi-divergence", version: 2, params: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 } });
  const first = within(dialog).getByRole("region", { name: "RSI-дивергенция 1" });
  expect(within(first).getByLabelText("Слева, свечей")).toHaveValue(3);
  expect(within(first).getByLabelText("Допуск, свечей")).toHaveValue(1);
  expect(within(first).getByLabelText("Мин. кратность")).toHaveValue(2);
  expect(within(first).getByLabelText("Цвет бычьей зоны")).toHaveValue("#22c55e");
  await user.clear(within(first).getByLabelText("Непрозрачность бычьей зоны, %")); await user.type(within(first).getByLabelText("Непрозрачность бычьей зоны, %"), "34");
  await user.click(within(first).getByRole("button", { name: "Применить RSI-дивергенция 1" }));
  expect(settings()[0]!.presentation).toMatchObject({ bullishOpacity: 34, bearishOpacity: 16 });
});
it("applies and persists independent imbalance source periods, fractional threshold and each state/side's styling", async () => {
  const { user, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить Имбаланс" }));
  const first = within(dialog).getByRole("region", { name: "Имбаланс 1" });
  expect(settings()[0]!.computation).toMatchObject({ definitionId: "imbalance", version: 1, params: { timeframes: ["1h", "4h", "1d", "1w"], minWidthPercent: 1 } });
  await user.click(within(first).getByRole("checkbox", { name: "15m" })); await user.click(within(first).getByRole("checkbox", { name: "1d" }));
  await user.clear(within(first).getByLabelText("Минимальная ширина, %")); await user.type(within(first).getByLabelText("Минимальная ширина, %"), "0.125");
  await user.click(within(first).getByText("Медвежьи открытые", { selector: "summary" }));
  const bearish = within(first).getByRole("group", { name: "Медвежьи открытые" });
  const visibility = within(first).getAllByLabelText("Показывать на графике");
  expect(visibility).toHaveLength(4);
  for (const control of visibility) expect(control).toBeChecked();
  await user.click(within(bearish).getByLabelText("Показывать на графике"));
  await user.clear(within(bearish).getByLabelText("Цвет границы")); await user.type(within(bearish).getByLabelText("Цвет границы"), "#abc");
  await user.clear(within(bearish).getByLabelText("Цвет заливки")); await user.type(within(bearish).getByLabelText("Цвет заливки"), "#123456");
  await user.clear(within(bearish).getByLabelText("Непрозрачность заливки, %")); await user.type(within(bearish).getByLabelText("Непрозрачность заливки, %"), "37");
  await user.clear(within(bearish).getByLabelText("Толщина 15m, px")); await user.type(within(bearish).getByLabelText("Толщина 15m, px"), "5");
  await user.selectOptions(within(bearish).getByLabelText("Тип границы"), "solid");
  expect(settings()[0]!.presentation.imbalanceStyles!.bearishOpen.fillOpacity).toBe(15);
  await user.click(within(first).getByRole("button", { name: "Применить Имбаланс 1" }));
  const applied = settings()[0]!;
  expect(applied.computation.params).toEqual({ timeframes: ["15m", "1h", "4h", "1w"], minWidthPercent: 0.125 });
  expect(applied.presentation.imbalanceStyles).toMatchObject({ bearishOpen: { visible: false }, bullishOpen: { visible: true }, bearishFilled: { visible: true }, bullishFilled: { visible: true } });
  expect(applied.presentation.imbalanceStyles!.bearishOpen).toMatchObject({ borderColor: "#abc", fillColor: "#123456", fillOpacity: 37, borderOpacity: 60, lineStyle: "solid", widths: { "15m": 5, "1w": 4 } });
  expect(applied.presentation.imbalanceStyles!.bearishFilled).toMatchObject({ fillColor: "#eab308", lineStyle: "dotted", widths: { "15m": 1 } });
  await user.click(within(first).getByRole("button", { name: "Скрыть Имбаланс 1" }));
  const persisted = parseChartWorkspace({ revision: 2, selectedInstrumentId: 7, pins: [], views: {}, indicators: settings(), rsiPanelRatio: 0.25 });
  expect(persisted.indicators).toEqual([{ ...applied, visible: false }]);
  for (const checkbox of within(first).getAllByRole("checkbox")) if ((checkbox as HTMLButtonElement).getAttribute("aria-checked") === "true") await user.click(checkbox);
  fireEvent.submit(first.querySelector("form")!);
  expect(within(first).getByRole("alert")).toHaveTextContent("хотя бы один период"); expect(settings()[0]!.computation.params).toEqual(applied.computation.params);
});
it("keeps legacy visible without a catalog entry and isolates directional forms and hidden style", async () => {
  const defs = parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions;
  const legacy = createChartIndicator(defs.find(d => d.id === "triangles")!, "old");
  const bear = createChartIndicator(defs.find(d => d.id === "triangles_bearish")!, "bear");
  Object.assign(bear.presentation.triangleStyle!, { bullishColor: "#123456", neutralArrowColor: "#345678" });
  const { user, dialog } = await open([legacy, bear]);
  const ui = within(dialog);
  expect(ui.queryByRole("button", { name: "Добавить Треугольники" })).toBeNull();
  await user.click(ui.getByRole("button", { name: "Добавить Бычьи треугольники v1" }));
  const bull = settings()[2]!;
  for (const [name, prefix] of [["Медвежьи треугольники 2", "Медвежий"], ["Бычьи треугольники 3", "Бычий"]] as const) {
    const region = within(ui.getByRole("region", { name }));
    const group = within(region.getByRole("group", { name: "Направления и формы" }));
    const forms = group.getAllByRole("checkbox");
    expect(forms).toHaveLength(3);
    ["восходящий", "симметричный", "нисходящий"].forEach((shape, index) => {
      expect(forms[index]).toHaveAccessibleName(`${prefix} ${shape}`);
      expect(forms[index]).toBeChecked();
    });
    expect(region.queryByText(/^Искать /)).toBeNull();
  }
  const region = within(ui.getByRole("region", { name: "Медвежьи треугольники 2" }));
  await user.click(region.getByRole("checkbox", { name: "Медвежий нисходящий" }));
  await user.click(region.getByText("Оформление линий и меток"));
  expect(region.queryByLabelText("Бычье: цвет линий")).toBeNull();
  expect(region.queryByLabelText("Нейтральная метка и линии")).toBeNull();
  fireEvent.change(region.getByLabelText("Медвежье: толщина линий"), { target: { value: "4" } });
  await user.click(region.getByRole("button", { name: "Применить Медвежьи треугольники 2" }));
  expect(settings()[1]!.presentation.triangleStyle).toEqual({ ...bear.presentation.triangleStyle, bearishWidth: 4 });
  expect(settings()[1]!.computation.params).toEqual({ ...bear.computation.params, bearishDescending: false });
  await user.click(ui.getByRole("button", { name: "Скрыть Треугольники 1" }));
  expect(settings()[0]).toEqual({ ...legacy, visible: false });
  await user.click(ui.getByRole("button", { name: "Удалить Треугольники 1" }));
  expect(settings()).toHaveLength(2); expect(settings()[1]).toEqual(bull);
});
it.each(["Бычьи", "Медвежьи"])("saves geometry settings alongside an unchanged v1 indicator: %s", async (side) => {
  const old = createChartIndicator(parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find(d => d.id === "triangles_bullish")!, "old");
  const { user, dialog } = await open([old], true);
  await user.click(within(dialog).getByRole("button", { name: `Добавить ${side} треугольники v2` }));
  const score = within(dialog).getByLabelText("Минимальное качество, баллы");
  fireEvent.change(score, { target: { value: "88" } });
  await user.click(within(dialog).getByLabelText("Учитывать тени свечей"));
  await user.click(within(dialog).getByRole("button", { name: `Применить ${side} треугольники 2` }));
  const saved = parseChartWorkspace({ revision: 1, selectedInstrumentId: 7, pins: [], views: {}, indicators: settings(), rsiPanelRatio: 0.25 });
  expect(saved.indicators[0]).toEqual(old);
  expect(saved.indicators[1]!.computation).toMatchObject({ version: 2, params: { minQuality: 88, minWaveTransitions: 2, minAmplitudePct: 60, multiScale: true, useWicks: false } });
});
it("keeps triangle filters with their thresholds and opens help without applying changes", async () => {
  const { user, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить Медвежьи треугольники v1" }));
  const region = within(dialog).getByRole("region", { name: "Медвежьи треугольники 1" });
  const ui = within(region);
  await user.click(ui.getByText("Расширенные параметры расчёта", { selector: "summary" }));
  const flags = ui.getAllByRole("checkbox").filter((flag) => flag.closest("fieldset"));
  expect(flags).toHaveLength(triangleBooleanKeys("triangles_bearish").length);
  for (const flag of flags) {
    const label = flag.closest("label")!;
    expect(within(label.parentElement!).getByRole("button", { name: `Пояснение: ${label.textContent}` })).toHaveAttribute("type", "button");
  }
  for (const key of TRIANGLE_NUMBER_KEYS) expect(region.querySelectorAll(`input[name="${key}"]`)).toHaveLength(1);
  for (const [label, keys] of [
    ["Полноценные колебания", ["minUpperThirdPct", "minLowerThirdPct", "minTransitions"]],
    ["Требовать флагшток", ["maxPoleBars", "minPoleRatio"]],
    ["Ограничить глубину коррекции флагштока", ["maxPoleCorrectionPct"]],
    ["Ограничить откат одной свечой", ["maxCounterCandlePct"]],
    ["Требовать рост объёма на пробое", ["volumeMultiplier"]],
    ["Требовать затухание объёма", []],
  ] as const) {
    const group = ui.getByRole("checkbox", { name: label }).closest("fieldset")!;
    expect(Array.from(group.querySelectorAll<HTMLInputElement>('input[type="number"]'), (input) => input.name)).toEqual(keys);
  }
  const filter = ui.getByRole("checkbox", { name: "Полноценные колебания" });
  await user.click(ui.getByRole("button", { name: "Пояснение: Полноценные колебания" }));
  expect(screen.getByRole("tooltip")).toHaveTextContent(/трет/);
  expect(filter).not.toBeChecked();
  await user.keyboard("{Escape}");
  expect(dialog).toBeVisible();
});
it("applies either triangle retracement filter independently without changing requirePole", async () => {
  const { user, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить Медвежьи треугольники v1" }));
  const ui = within(within(dialog).getByRole("region", { name: "Медвежьи треугольники 1" }));
  await user.click(ui.getByText("Расширенные параметры расчёта", { selector: "summary" }));
  expect(ui.getByText(/нужен валидный флагшток/)).toBeInTheDocument();
  expect(settings()[0]!.computation.params).toMatchObject({ requirePoleCorrection: false, maxPoleCorrectionPct: 50, requireCounterCandle: false, maxCounterCandlePct: 40 });
  const correction = ui.getByRole("checkbox", { name: "Ограничить глубину коррекции флагштока" });
  const counter = ui.getByRole("checkbox", { name: "Ограничить откат одной свечой" });
  const apply = ui.getByRole("button", { name: "Применить Медвежьи треугольники 1" });
  for (const [label, value] of [["Максимальная глубина коррекции флагштока, %", "52.5"], ["Максимальный откат одной свечой, %", "48.25"]] as const) {
    const input = ui.getByLabelText(label);
    expect(input).toHaveAttribute("min", "0"); expect(input).toHaveAttribute("max", "100"); expect(input).toHaveAttribute("step", "any");
    await user.clear(input); await user.type(input, value);
  }
  await user.click(correction); await user.click(apply);
  expect(settings()[0]!.computation.params).toMatchObject({ requirePole: false, requirePoleCorrection: true, maxPoleCorrectionPct: 52.5, requireCounterCandle: false, maxCounterCandlePct: 48.25 });
  await user.click(correction); await user.click(counter); await user.click(apply);
  expect(settings()[0]!.computation.params).toMatchObject({ requirePole: false, requirePoleCorrection: false, requireCounterCandle: true });
});
it("adds triangles v1, preserves ordered periods, expands presets and persists all advanced computation/style settings", async () => {
  const { user, dialog } = await open(); await user.click(within(dialog).getByRole("button", { name: "Добавить Бычьи треугольники v1" }));
  const first = within(dialog).getByRole("region", { name: "Бычьи треугольники 1" }); const initial = settings()[0]!;
  expect(initial.computation).toMatchObject({ definitionId: "triangles_bullish", version: 1, params: { timeframes: ["5m", "15m", "30m", "1h", "4h"], minTouches: 5, minCompressionPct: 25, atrPeriod: 14, requirePole: false, requireVolumeFade: false, requireVolumeSpike: false } });
  expect(initial.presentation.triangleStyle).toMatchObject({ bullishColor: "#22c55e", bearishColor: "#ef4444", bullishArrowColor: "#22c55e", bullishTextColor: "#22c55e", bearishTextColor: "#ef4444", showTouches: true, showCompleted: true });
  await user.click(within(first).getByRole("button", { name: "Выше 15m" })); await user.click(within(first).getByRole("button", { name: "Удалить период 30m" }));
  await user.selectOptions(within(first).getByLabelText("Добавить период"), "1m"); await user.click(within(first).getByRole("button", { name: "Добавить период" }));
  await user.selectOptions(within(first).getByLabelText("Пресет касаний / сжатия"), "6:35");
  await user.click(within(first).getByText("Расширенные параметры расчёта", { selector: "summary" }));
  await user.click(within(first).getByRole("checkbox", { name: "Бычий восходящий" })); await user.click(within(first).getByRole("checkbox", { name: "Требовать флагшток" }));
  const filter = within(first).getByRole("checkbox", { name: "Полноценные колебания" });
  expect(filter).not.toBeChecked();
  await user.click(filter);
  const upper = within(first).getByLabelText("Мин. свечей в верхней трети, %");
  expect(upper).toHaveValue(20);
  await user.clear(upper); await user.type(upper, "85");
  await user.click(within(first).getByRole("button", { name: "Применить Бычьи треугольники 1" }));
  expect(within(first).getByText(/Сумма долей свечей/)).toBeInTheDocument();
  await user.clear(upper); await user.type(upper, "22.5");
  await user.clear(within(first).getByLabelText("Мин. касаний")); await user.type(within(first).getByLabelText("Мин. касаний"), "10");
  await user.clear(within(first).getByLabelText("Мин. сжатие, %")); await user.type(within(first).getByLabelText("Мин. сжатие, %"), "40");
  await user.clear(within(first).getByLabelText("Отступ слева, минут")); await user.type(within(first).getByLabelText("Отступ слева, минут"), "0");
  await user.click(within(first).getByText("Оформление линий и меток", { selector: "summary" }));
  await user.clear(within(first).getByLabelText("Бычье: цвет линий")); await user.type(within(first).getByLabelText("Бычье: цвет линий"), "#123456");
  await user.clear(within(first).getByLabelText("Размер стрелки, px")); await user.type(within(first).getByLabelText("Размер стрелки, px"), "18");
  await user.click(within(first).getByRole("checkbox", { name: "Показывать разрушенные" }));
  await user.click(within(first).getByRole("button", { name: "Применить Бычьи треугольники 1" }));
  const applied = settings()[0]!; expect(applied.computation.params).toMatchObject({ timeframes: ["15m", "5m", "1h", "4h", "1m"], bullishAscending: false, requirePole: true, minTouches: 10, minCompressionPct: 40, gapLeftMinutes: 0 });
  expect(applied.computation.params).toMatchObject({ requireOscillations: true, minUpperThirdPct: 22.5, minLowerThirdPct: 20, minTransitions: 3 });
  expect(applied.presentation.triangleStyle).toMatchObject({ bullishColor: "#123456", arrowSize: 18, showInvalidated: false });
  expect(parseChartWorkspace({ revision: 1, selectedInstrumentId: 7, pins: [], views: {}, indicators: [applied], rsiPanelRatio: 0.25 }).indicators[0]).toEqual(applied);
}, 15000);
it("previews a palette color and saves it only when the indicator form is applied", async () => {
  const { user, dialog } = await open();
  await user.click(within(dialog).getByRole("button", { name: "Добавить RSI" }));
  const first = within(dialog).getByRole("region", { name: "RSI 1" });
  const original = settings()[0]!.presentation.color;
  await user.click(within(first).getByRole("button", { name: "Выбрать цвет" }));
  await user.click(screen.getByRole("button", { name: "#4caf50" }));
  expect(within(first).getByLabelText("Цвет линии")).toHaveValue("#4caf50");
  expect(first.querySelector('[data-slot="color-swatch"]')).toHaveStyle({ backgroundColor: "#4caf50" });
  expect(settings()[0]!.presentation.color).toBe(original);
  await user.click(within(first).getByRole("button", { name: "Применить RSI 1" }));
  expect(settings()[0]!.presentation.color).toBe("#4caf50");
});
