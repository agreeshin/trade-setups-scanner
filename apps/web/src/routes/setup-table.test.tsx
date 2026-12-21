import { act, cleanup, fireEvent, render as renderTest, screen, within } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";
import { SetupTable } from "./setup-table";
import type { ReplaySetupRow, SetupRow } from "./platform-controls";
import { applyInterfaceSettings } from "../lib/datetime-format";
import type { AdaptiveExpectancySnapshot, AdaptiveRecommendation } from "../lib/setup-recommendation";
import { RouteActiveContext } from "./route-active";
import type { SetupTradeOutcome } from "../lib/setup-outcomes-api";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";

afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); localStorage.clear(); applyInterfaceSettings({ timezone: "auto" }); });
const setup: SetupRow = { exchange: "bybit", category: "linear", symbol: "BTCUSDT", algorithmId: "price_volume_spike", openTimeUnix: 100, closeTimeUnix: 200, closePrice: "100" };
const tradeOutcome: SetupTradeOutcome = { status: "tp", entryTimeUnix: 200, entryPrice: 100, gateThreshold: null, tpPrice: 110, slPrice: 95, closeTimeUnix: Date.parse("2026-11-19T23:30:00Z") / 1000, closePrice: 0.00007421, riskReturn: 2, evaluatedAtUnix: 1795125600, observedThroughUnix: 1795125540, isFinal: true };
const render = (ui: ReactElement) => renderTest(ui, { wrapper: MemoryRouter });

// Display fields from ResistanceShortSetup/setup_dto, not a runtime capture.
const nativeReplaySetup = { ...setup, id: "native-replay-opaque-id", algorithmId: "resistance_short", algorithmVersion: "1.0.0",
  direction: "short", score: 7, params: resistanceAlgorithm.params } satisfies ReplaySetupRow;

it.each([7, 0])("renders native raw SHORT and its saved resistance score without a WATCH or synthetic recommendation (%s)", async (score) => {
  const fetch = vi.fn(); vi.stubGlobal("fetch", fetch);
  const saved = { ...nativeReplaySetup, score };
  const before = JSON.stringify(saved);
  render(<SetupTable setups={[saved]} />);
  expect(screen.getByLabelText("Исходный сетап SHORT")).toHaveTextContent("SHORT");
  expect(screen.queryByText("WATCH")).not.toBeInTheDocument();
  expect(screen.queryByLabelText("Рекомендация SHORT")).not.toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "График BTCUSDT" })).not.toBeInTheDocument();
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("Направление raw-сетапа").nextElementSibling).toHaveTextContent("SHORT");
  expect(screen.getByText("Score сопротивлений").nextElementSibling).toHaveTextContent(String(score));
  expect(screen.getByText(JSON.stringify(resistanceAlgorithm.params.pivot))).toBeVisible();
  expect(screen.queryByText("Изменение цены (%)")).not.toBeInTheDocument();
  expect(screen.queryByText("Оборот к длинной базе")).not.toBeInTheDocument();
  expect(JSON.stringify(saved)).toBe(before);
  expect(fetch).not.toHaveBeenCalled();
});

it.each([undefined, null, NaN, Infinity, -1, 1.5, "7"])("does not invent or coerce a missing or invalid native score (%s)", async (score) => {
  const saved = { ...nativeReplaySetup, score } as unknown as ReplaySetupRow;
  render(<SetupTable setups={[saved]} />);
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("Score сопротивлений").nextElementSibling).toHaveTextContent("Недоступно");
  expect(screen.getByLabelText("Исходный сетап SHORT")).toHaveTextContent("SHORT");
  expect(screen.queryByText(/NaN|Infinity|undefined/)).not.toBeInTheDocument();
});

it.each([undefined, "long"])("does not infer native direction or fall back to WATCH when raw metadata is unsupported (%s)", async (direction) => {
  render(<SetupTable setups={[{ ...nativeReplaySetup, direction } as unknown as ReplaySetupRow]} />);
  expect(screen.getByText("Направление недоступно")).toHaveAttribute("data-slot", "badge");
  expect(screen.queryByLabelText("Исходный сетап SHORT")).not.toBeInTheDocument();
  expect(screen.queryByText("WATCH")).not.toBeInTheDocument();
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("Направление raw-сетапа").nextElementSibling).toHaveTextContent("Недоступно");
});

it.each(["price_volume_spike", "price_drop_volume_spike"])("keeps %s raw WATCH and its legacy metrics even if native-like extra fields are present", async (algorithmId) => {
  render(<SetupTable setups={[{ ...setup, algorithmId, direction: "short", score: 7,
    details: { growthPct: "-12.345", volumeLongRatio: "3", volumeShortRatio: "4", overLong: true, overShort: false, missingMinutes: 2 } }]} />);
  expect(screen.getByText("WATCH")).toHaveAttribute("title", "Исходное нейтральное событие детектора");
  expect(screen.queryByLabelText("Исходный сетап SHORT")).not.toBeInTheDocument();
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("-12.345%")).toBeVisible();
  expect(screen.getByText("3.0000×")).toBeVisible();
  expect(screen.queryByText("Score сопротивлений")).not.toBeInTheDocument();
});

it("keeps native raw direction separate from a saved adaptive recommendation", () => {
  render(<SetupTable setups={[{ ...nativeReplaySetup, recommendation }]} />);
  expect(screen.getByLabelText("Исходный сетап SHORT")).toHaveTextContent("SHORT");
  expect(screen.getByLabelText("Рекомендация SHORT")).toHaveTextContent("SHORT");
  expect(screen.queryByText("WATCH")).not.toBeInTheDocument();
});

it("never coerces an opaque or numeric-looking native replay ID into a saved chart ID", () => {
  render(<SetupTable setups={[nativeReplaySetup, { ...nativeReplaySetup, id: "41", symbol: "STRINGUSDT" }, { ...setup, id: 42, symbol: "SAVEDUSDT" }]} />);
  expect(screen.queryByRole("link", { name: "График BTCUSDT" })).not.toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "График STRINGUSDT" })).not.toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Открыть график SAVEDUSDT" })).toBeInTheDocument();
});

it("renders a nested resistance snapshot including false without blocking chart navigation", async () => {
  render(<SetupTable setups={[{ ...setup, id: 41, algorithmId: resistanceAlgorithm.id, params: { ...resistanceAlgorithm.params, requireDivergence: false } }]} />);
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText(JSON.stringify(resistanceAlgorithm.params.pivot))).toBeVisible();
  expect(screen.getByText("false")).toBeVisible();
  expect(screen.getByRole("button", { name: "Открыть график BTCUSDT" })).toBeInTheDocument();
});

it("offers chart navigation by instrument identity without requiring a saved setup ID, causes, a recommendation or an outcome", () => {
  const fetch = vi.fn(); vi.stubGlobal("fetch", fetch);
  render(<SetupTable setups={[
    { ...setup, id: 41, algorithmId: "future-short", exchange: "other", symbol: "UNKNOWNUSDT", recommendation: null, tradeOutcome: null, details: null },
    { ...setup, id: 42, symbol: "OLDUSDT", algorithmId: "legacy-watch" },
    { ...setup, symbol: "REPLAYUSDT" }, { ...setup, id: 2147483648, symbol: "INVALIDUSDT" },
  ]} />);
  for (const symbol of ["UNKNOWNUSDT", "OLDUSDT", "REPLAYUSDT", "INVALIDUSDT"]) {
    expect(screen.getByRole("button", { name: `Открыть график ${symbol}` })).toBeInTheDocument();
  }
  expect(screen.queryByRole("link", { name: /График/ })).toBeNull();
  expect(fetch).not.toHaveBeenCalled();
});

it("opens the ordinary chart from the instrument name, remembers the chosen timeframe and centers the setup moment", async () => {
  localStorage.setItem("trade-setups-setup-chart-timeframe", "5m");
  const fetch = vi.fn((): Promise<Response> => Promise.resolve(new Response(JSON.stringify({
    instruments: [{ id: 42, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active" }],
  }), { status: 200 })));
  vi.stubGlobal("fetch", fetch);
  const ChartProbe = () => <output aria-label="Chart URL">{useLocation().pathname}{useLocation().search}</output>;
  render(<Routes>
    <Route path="/" element={<SetupTable setups={[setup]} />} />
    <Route path="/chart" element={<ChartProbe />} />
  </Routes>);
  const instrument = screen.getByRole("button", { name: "Открыть график BTCUSDT" });
  expect(instrument).toHaveClass("cursor-pointer", "text-primary");
  await userEvent.click(instrument);
  expect(screen.getByRole("dialog", { name: "Переход к графику BTCUSDT" })).toBeVisible();
  expect(screen.getByLabelText("Таймфрейм")).toHaveValue("5m");
  fireEvent.change(screen.getByLabelText("Таймфрейм"), { target: { value: "15m" } });
  await userEvent.click(screen.getByRole("button", { name: "Перейти" }));
  expect(await screen.findByLabelText("Chart URL")).toHaveTextContent("/chart?mode=workspace&instrumentId=42&tf=15m&from=0&to=360000");
  expect(localStorage.getItem("trade-setups-setup-chart-timeframe")).toBe("15m");
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(screen.queryByRole("dialog", { name: "Переход к графику BTCUSDT" })).not.toBeInTheDocument();
});

it.each([
  { risk: 2, status: "tp" as const, text: "+2.00 R", color: "text-success", label: "TP" },
  { risk: -1, status: "sl" as const, text: "-1.00 R", color: "text-danger", label: "SL" },
  { risk: 0, status: "tp" as const, text: "+0.00 R", color: "text-muted-foreground", label: "TP" },
  { risk: null, status: "unclosed" as const, text: "—", color: "text-muted-foreground", label: "Не закрылась" },
  { risk: null, status: "no_data" as const, text: "—", color: "text-muted-foreground", label: "Нет данных" },
  { risk: null, status: "gate_failed" as const, text: "—", color: "text-muted-foreground", label: "Гейт не пройден" },
])("renders stored $status with signed R and $color without recalculating", ({ risk, status, text, color, label }) => {
  const fetch = vi.fn(); vi.stubGlobal("fetch", fetch);
  render(<SetupTable showOutcomes setups={[{ ...setup, tradeOutcome: { ...tradeOutcome, status, riskReturn: risk } }]} />);
  const row = within(screen.getAllByRole("row")[1]!);
  expect(row.getByText(text)).toHaveClass(color);
  expect(row.getAllByText(label, { selector: '[data-slot="badge"]' })[0]).toBeVisible();
  expect(fetch).not.toHaveBeenCalled();
});

it("distinguishes missing recommended results and WATCH, leaving replay columns unchanged", () => {
  const view = render(<SetupTable showOutcomes setups={[{ ...setup, id: 1, recommendation }, { ...setup, id: 2, symbol: "WATCHUSDT" }]} />);
  expect(screen.getByText("Не рассчитано")).toHaveAttribute("data-slot", "badge"); expect(screen.getByText("Неприменимо")).toHaveAttribute("data-slot", "badge");
  expect(screen.queryByText("+0.00 R")).not.toBeInTheDocument();
  view.rerender(<SetupTable setups={[{ ...setup, tradeOutcome }]} />);
  expect(screen.queryByRole("columnheader", { name: "Результат сделки" })).not.toBeInTheDocument();
});

it("shows exit price and trade close in the configured timezone without changing signal close", async () => {
  applyInterfaceSettings({ timezone: "Asia/Yekaterinburg" });
  render(<SetupTable showOutcomes setups={[{ ...setup, tradeOutcome }]} />);
  expect(screen.getByRole("columnheader", { name: "Закрытие сигнала" })).toBeInTheDocument();
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("Закрытие сделки (Asia/Yekaterinburg)").nextElementSibling).toHaveTextContent("20.11.2026, 04:30:00");
  expect(screen.getByText("Цена закрытия сделки").nextElementSibling).toHaveTextContent("0.00007421");
  act(() => { applyInterfaceSettings({ timezone: "UTC" }); });
  expect(screen.getByText("Закрытие сделки (UTC)").nextElementSibling).toHaveTextContent("19.11.2026, 23:30:00");
});

it("keeps metrics collapsed until requested and shows rounded display ratios and snapshot", async () => {
  render(<SetupTable setups={[{ ...setup, algorithmVersion: "v2", params: { windowMinutes: 5 }, details: { growthPct: "12.345", volumeLongRatio: "3.123456", volumeShortRatio: "4", overLong: true, overShort: true, missingMinutes: 2 } }]} />);
  expect(screen.getByText("3.1235×")).not.toBeVisible();
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("3.1235×")).toBeVisible();
  expect(screen.getByText("4.0000×")).toBeVisible();
  expect(screen.getByText("12.345%")).toBeVisible();
  expect(screen.getByText("Обе базы")).toBeVisible();
  expect(screen.getByText("Пропущено минут").nextElementSibling).toHaveTextContent("2");
  expect(screen.getByText("v2")).toBeVisible();
  expect(screen.getByText("windowMinutes")).toBeVisible();
});

it.each([[true, false, "Длинная база"], [false, true, "Короткая база"], [false, false, "Ни одна"]] as const)("shows branch flags %s/%s without inventing a denominator", async (overLong, overShort, label) => {
  render(<SetupTable setups={[{ ...setup, details: { growthPct: null, volumeLongRatio: null, volumeShortRatio: "Infinity", overLong, overShort, missingMinutes: 0 } }]} />);
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getAllByText("нет базы/не определено")).toHaveLength(2);
  expect(screen.getByText(label)).toBeVisible();
  expect(screen.queryByText(/Infinity/)).not.toBeInTheDocument();
});

it("renders old persisted setups without fabricated metrics", async () => {
  render(<SetupTable setups={[setup]} />);
  await userEvent.click(screen.getByText("Подробности BTCUSDT"));
  expect(screen.getByText("Не сохранены для этой записи.")).toBeVisible();
  expect(screen.queryByText("Версия алгоритма")).not.toBeInTheDocument();
  expect(screen.queryByText("Параметры алгоритма")).not.toBeInTheDocument();
  expect(screen.getByText("WATCH")).toBeInTheDocument();
  expect(screen.queryByRole("button", { name: /Условия сетапа/ })).not.toBeInTheDocument();
});

const signalAt = Date.parse("2026-11-12T19:43:00Z") / 1000;
const recommendation: AdaptiveRecommendation = { direction: "short", tpPct: 14, slPct: 4, rawR: 0.32, meanR: 0.21, robustScore: 0.01, timeShiftMinutes: 3, priceChangePct: 1, externalName: "<b>Сохранённое имя</b>", studyId: 42, generationId: 7, slotId: 5, ownerId: "admin", clusterEnabled: true, clusterGapMinutes: 480,
  params: { priceGrowthPct: "12", windowMinutes: 5, baselineLongDays: 30, baselineShortDays: 7, volumeMultiplier: "3", cooldownMinutes: 5, maxGapPercent: "1", maxConsecutiveGapMinutes: 5, requiredRecentMinutes: 10 },
  provenance: { algorithmId: "price_volume_spike", algorithmVersion: "1.1.1", optimizerVersion: "continuous-v1", seed: 42, snapshotHash: "frozen", capturedAt: "2026-11-12T19:43:00Z", fromUnix: signalAt - 86400, toUnix: signalAt, observationCutoff: signalAt } };

const expectancy: AdaptiveExpectancySnapshot = {
  calculationVersion: 2, timezone: "UTC", studyId: 42, generationId: 7, slotId: 5, derivedSnapshotId: "derived-42", sourceSnapshotHash: "frozen", sourceCutoff: signalAt,
  fromUnix: signalAt - 86400, toUnix: signalAt, periodDays: 1, selectedMeanR: { status: "available", value: 0.32 }, tpCount: 5, slCount: 3, closedCount: 8,
  winRatePct: { status: "available", value: 62.5 }, matrixMeanR: { status: "available", value: 0.21 }, trendDeltaR: { status: "available", value: -0.12 },
  forecastR: { status: "available", value: 0.44 }, forecastAtUnix: signalAt,
  imageKey: { studyId: "42", derivedSnapshotId: "derived-42", inputSnapshotHash: "frozen", tpPct: 14, slPct: 4, calculationVersion: 2, timezone: "UTC", renderVersion: 1 },
};

it("exposes the immutable recommendation on hover/focus and tap dialog without replacing source WATCH", async () => {
  applyInterfaceSettings({ timezone: "UTC" }); vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  const { container } = render(<SetupTable setups={[{ ...setup, closeTimeUnix: signalAt, recommendation }]} />);
  expect(screen.getByText("WATCH")).toBeInTheDocument();
  expect(screen.getByLabelText("Рекомендация SHORT")).toHaveTextContent("SHORT");
  const trigger = screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 42/ });
  expect(container.querySelector("b")).toBeNull();
  await userEvent.hover(trigger);
  expect(screen.getByRole("tooltip")).toHaveTextContent("выше 101.00 USDT");
  expect(screen.getByRole("tooltip")).toHaveTextContent("Среднее МО за последние 1 суток: +0.32 R");
  expect(screen.getByRole("tooltip")).toHaveTextContent("В среднем для других уровней TP и SL: +0.21 R");
  expect(screen.getByRole("tooltip")).toHaveTextContent("Прогноз МО торговли: недоступно");
  expect(trigger).toHaveAttribute("aria-describedby", screen.getByRole("tooltip").id);
  await userEvent.unhover(trigger);
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  await userEvent.tab();
  expect(screen.getByRole("button", { name: "Открыть график BTCUSDT" })).toHaveFocus();
  await userEvent.tab();
  expect(trigger).toHaveFocus(); expect(screen.getByRole("tooltip")).toBeInTheDocument();
  await userEvent.keyboard("{Escape}");
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  await userEvent.click(trigger);
  const dialog = screen.getByRole("dialog", { name: "Условия сетапа BTCUSDT" });
  expect(dialog).toHaveTextContent("Цена: 100.00 USDT");
  expect(dialog).toHaveTextContent("<b>Сохранённое имя</b>");
  expect(dialog).toHaveTextContent("поколение #7");
  expect(dialog).not.toHaveTextContent("сетапов в день");
  expect(dialog.querySelector("b")).toBeNull();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  expect(trigger).toHaveFocus();
});

it("marks an elapsed recommendation and keeps two profile events instead of collapsing their shared raw time", async () => {
  vi.spyOn(Date, "now").mockReturnValue((signalAt + 600) * 1000);
  render(<SetupTable setups={[
    { ...setup, id: 1, closeTimeUnix: signalAt, recommendation },
    { ...setup, id: 2, closeTimeUnix: signalAt, recommendation: { ...recommendation, direction: "long", studyId: 43, externalName: "Второй снимок" } },
  ]} />);
  expect(screen.getAllByRole("row")).toHaveLength(3);
  expect(screen.getAllByText("WATCH")).toHaveLength(2);
  await userEvent.click(screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 43/ }));
  const dialog = screen.getByRole("dialog");
  expect(dialog).toHaveTextContent("рекомендуемое время уже прошло");
  expect(dialog).toHaveTextContent("будет ниже 99.00 USDT");
  expect(dialog).not.toHaveTextContent("через 3 мин");
});
it("retains an open recommendation when refreshed rows change, disappear or become empty", async () => {
  vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  const selected = { ...setup, id: 1, closeTimeUnix: signalAt, recommendation };
  const view = render(<SetupTable setups={[selected]} />);
  await userEvent.click(screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 42/ }));
  const dialog = screen.getByRole("dialog");
  view.rerender(<SetupTable setups={[{ ...selected, closePrice: "999", recommendation: { ...recommendation, studyId: 99, generationId: 88, externalName: "Новое имя" } }]} />);
  expect(screen.getByRole("dialog")).toBe(dialog);
  expect(dialog).toHaveTextContent("исследование #42"); expect(dialog).toHaveTextContent("поколение #7");
  expect(dialog).toHaveTextContent("Цена: 100.00 USDT"); expect(dialog).not.toHaveTextContent("Новое имя");
  view.rerender(<SetupTable setups={[{ ...selected, id: 2, symbol: "ETHUSDT" }]} />);
  expect(screen.getByRole("dialog")).toBe(dialog); expect(dialog).toHaveTextContent("Условия сетапа BTCUSDT");
  view.rerender(<SetupTable setups={[]} />);
  expect(screen.getByRole("dialog")).toBe(dialog);
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  expect(screen.getByRole("region", { name: "Список сетапов" })).toHaveFocus();
});

it("keeps a visible tooltip snapshot stable while its row props refresh", () => {
  vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  const selected = { ...setup, id: 1, closeTimeUnix: signalAt, recommendation };
  const view = render(<SetupTable setups={[selected]} />);
  fireEvent.focus(screen.getByRole("button", { name: /Условия сетапа BTCUSDT/ }));
  expect(screen.getByRole("tooltip")).toHaveTextContent("Цена: 100.00 USDT");
  view.rerender(<SetupTable setups={[{ ...selected, closePrice: "999", recommendation: { ...recommendation, externalName: "Новое имя" } }]} />);
  expect(screen.getByRole("tooltip")).toHaveTextContent("Цена: 100.00 USDT");
  expect(screen.getByRole("tooltip")).not.toHaveTextContent("Новое имя");
});

it("updates only the visible display clock and releases its interval on unmount", () => {
  vi.useFakeTimers(); vi.setSystemTime(signalAt * 1000);
  const view = render(<RouteActiveContext.Provider value><SetupTable setups={[{ ...setup, closeTimeUnix: signalAt, recommendation }]} /></RouteActiveContext.Provider>);
  expect(vi.getTimerCount()).toBe(0);
  fireEvent.focus(screen.getByRole("button", { name: /Условия сетапа BTCUSDT/ }));
  expect(vi.getTimerCount()).toBe(1);
  act(() => { vi.advanceTimersByTime(181_000); });
  expect(screen.getByRole("tooltip")).toHaveTextContent("рекомендуемое время уже прошло");
  view.rerender(<RouteActiveContext.Provider value={false}><SetupTable setups={[{ ...setup, closeTimeUnix: signalAt, recommendation }]} /></RouteActiveContext.Provider>);
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  expect(vi.getTimerCount()).toBe(0);
  view.unmount(); expect(vi.getTimerCount()).toBe(0);
});

it("renders semantic bold/code snapshot text on keyboard and touch without any chart or analytics fetch", async () => {
  applyInterfaceSettings({ timezone: "UTC" }); vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  const fetch = vi.fn(); vi.stubGlobal("fetch", fetch);
  render(<SetupTable setups={[{ ...setup, closeTimeUnix: signalAt, recommendation: { ...recommendation, rawSignalAt: signalAt, expectancy } }]} />);
  const trigger = screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 42/ });
  await userEvent.tab(); expect(screen.getByRole("button", { name: "Открыть график BTCUSDT" })).toHaveFocus();
  await userEvent.tab(); expect(trigger).toHaveFocus();
  const tooltip = screen.getByRole("tooltip");
  expect([...tooltip.querySelectorAll("strong")].map((node) => node.textContent)).toEqual(["Условия сделки:", "Матожидание торговли:"]);
  const codeValues = [...tooltip.querySelectorAll("code")].map((node) => node.textContent);
  expect(codeValues).toEqual(["BTCUSDT", "100.00", "19:46:00 UTC", "3", "14%", "4%", "101.00", "+0.44 R", "1", "+0.32 R", "1", "-0.12 R", "62.5%", "+0.21 R"]);
  expect(tooltip).toHaveTextContent("Исследование №42 от 12.11.2026"); expect(tooltip).not.toHaveTextContent("2026-11-12");
  expect(tooltip.querySelector("b")).toBeNull(); expect(tooltip).toHaveTextContent("<b>Сохранённое имя</b>");
  await userEvent.keyboard("{Enter}");
  const dialog = screen.getByRole("dialog", { name: "Условия сетапа BTCUSDT" });
  expect(dialog.querySelector("pre")?.textContent).toBe(tooltip.querySelector("pre")?.textContent);
  expect(dialog.querySelectorAll("strong")).toHaveLength(2); expect(dialog.querySelector("img")).toBeNull();
  await userEvent.keyboard("{Escape}"); expect(screen.queryByRole("dialog")).not.toBeInTheDocument(); expect(trigger).toHaveFocus();
  await userEvent.pointer([{ keys: "[TouchA>]", target: trigger }, { keys: "[/TouchA]" }]);
  expect(screen.getByRole("dialog")).toHaveTextContent("Прогноз МО торговли: +0.44 R");
  expect(fetch).not.toHaveBeenCalled();
});

it("retains frozen enrichment in hover and dialog while incoming rows change or are removed", async () => {
  vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  const selected = { ...setup, id: 1, closeTimeUnix: signalAt, recommendation: { ...recommendation, expectancy } };
  const view = render(<SetupTable setups={[selected]} />);
  const trigger = screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 42/ });
  fireEvent.focus(trigger);
  expect(screen.getByRole("tooltip")).toHaveTextContent("Прогноз МО торговли: +0.44 R");
  const updated = { ...selected, recommendation: { ...selected.recommendation, expectancy: { ...expectancy, forecastR: { status: "available" as const, value: 0.99 } } } };
  view.rerender(<SetupTable setups={[updated]} />);
  expect(screen.getByRole("tooltip")).toHaveTextContent("Прогноз МО торговли: +0.44 R");
  expect(screen.getByRole("tooltip")).not.toHaveTextContent("+0.99 R");
  await userEvent.click(trigger);
  expect(screen.getByRole("dialog")).toHaveTextContent("Прогноз МО торговли: +0.44 R");
  view.rerender(<SetupTable setups={[]} />);
  expect(screen.getByRole("dialog")).toHaveTextContent("Прогноз МО торговли: +0.44 R");
  expect(screen.getByRole("dialog")).toHaveTextContent("Исследование №42");
});

it("shows malformed enrichment as unavailable but preserves WATCH, direction and saved trade conditions", async () => {
  vi.spyOn(Date, "now").mockReturnValue(signalAt * 1000);
  render(<SetupTable setups={[{ ...setup, closeTimeUnix: signalAt, recommendation: { ...recommendation, expectancy: { ...expectancy, forecastAtUnix: signalAt + 180 } } }]} />);
  expect(screen.getByText("WATCH")).toBeInTheDocument(); expect(screen.getByLabelText("Рекомендация SHORT")).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: /Условия сетапа BTCUSDT.*исследование 42/ }));
  const dialog = screen.getByRole("dialog");
  expect(dialog).toHaveTextContent("Прогноз МО торговли: недоступно (снимок метрик некорректен или не относится к этому сетапу)");
  expect(dialog).toHaveTextContent("выше 101.00 USDT"); expect(dialog).toHaveTextContent("+0.32 R"); expect(dialog).toHaveTextContent("+0.21 R");
  expect(dialog).not.toHaveTextContent("+0.44 R"); expect(dialog).not.toHaveTextContent("62.5%");
});
