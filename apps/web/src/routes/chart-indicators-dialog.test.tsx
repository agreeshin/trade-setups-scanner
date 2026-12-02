import { useState } from "react";
import { cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";
import { chartIndicatorCatalogFixture } from "../../test/chart-indicator-fixture";
import type { ChartIndicator } from "../lib/chart-indicators";
import { ChartIndicatorsDialog } from "./chart-indicators-dialog";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });
function Harness() {
  const [settings, setSettings] = useState<ChartIndicator[]>([]);
  return <><output data-testid="settings">{JSON.stringify(settings)}</output><ChartIndicatorsDialog indicators={settings} onChange={setSettings} timeframe="5m" /></>;
}
const settings = () => JSON.parse(screen.getByTestId("settings").textContent) as ChartIndicator[];
async function open() {
  const fetch = vi.fn(() => Promise.resolve(new Response(JSON.stringify(chartIndicatorCatalogFixture)))); vi.stubGlobal("fetch", fetch);
  const user = userEvent.setup(); render(<Harness />); await user.click(screen.getByRole("button", { name: "Индикаторы" }));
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
  expect(fetch).toHaveBeenCalledTimes(1); expect(fetch).toHaveBeenCalledWith("/v1/chart/indicators", expect.anything());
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
  expect(settings()[0]!.computation).toMatchObject({ definitionId: "rsi-divergence", version: 1, params: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 } });
  const first = within(dialog).getByRole("region", { name: "RSI-дивергенция 1" });
  expect(within(first).getByLabelText("Слева, свечей")).toHaveValue(3);
  expect(within(first).getByLabelText("Допуск, свечей")).toHaveValue(1);
  expect(within(first).getByLabelText("Мин. кратность")).toHaveValue(2);
  expect(within(first).getByLabelText("Цвет бычьей зоны")).toHaveValue("#22c55e");
  await user.clear(within(first).getByLabelText("Непрозрачность бычьей зоны, %")); await user.type(within(first).getByLabelText("Непрозрачность бычьей зоны, %"), "34");
  await user.click(within(first).getByRole("button", { name: "Применить RSI-дивергенция 1" }));
  expect(settings()[0]!.presentation).toMatchObject({ bullishOpacity: 34, bearishOpacity: 16 });
});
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
