import { cleanup, fireEvent, render as renderTest, screen } from "@testing-library/react";
import type { ReactElement } from "react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes, useLocation } from "react-router";
import { afterEach, expect, it, vi } from "vitest";
import { SetupOutcomesTable } from "./setup-outcomes-table";
import { setupChartPath, setupChartWindow } from "../lib/setup-chart-navigation";
import type { ChartTimeframe } from "../lib/chart-api";

afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals(); localStorage.clear(); });
const render = (ui: ReactElement) => renderTest(ui, { wrapper: MemoryRouter });
const atUnix = 86_400 * 100 + 1_800;
const setup = {
  id: 1, symbol: "OUTUSDT", exchange: "bybit", category: "linear", setupTimeUnix: atUnix,
  entryPrice: 100, tpPrice: 120, slPrice: 96, closeTimeUnix: atUnix + 3_600, closePrice: 120,
  riskReturn: 4, status: "tp" as const, studyId: 49,
};

it("opens the ordinary chart from an outcome row and remembers the selected timeframe", async () => {
  localStorage.setItem("trade-setups-setup-chart-timeframe", "1h");
  const fetch = vi.fn((): Promise<Response> => Promise.resolve(new Response(JSON.stringify({
    instruments: [{ id: 42, exchange: "bybit", category: "linear", symbol: "OUTUSDT", status: "active" }],
  }), { status: 200 })));
  vi.stubGlobal("fetch", fetch);
  const ChartProbe = () => <output aria-label="Chart URL">{useLocation().pathname}{useLocation().search}</output>;
  render(<Routes>
    <Route path="/" element={<SetupOutcomesTable setups={[setup]} />} />
    <Route path="/chart" element={<ChartProbe />} />
  </Routes>);
  await userEvent.click(screen.getByRole("button", { name: "Открыть график OUTUSDT" }));
  expect(screen.getByRole("dialog", { name: "Переход к графику OUTUSDT" })).toBeVisible();
  expect(screen.getByLabelText("Таймфрейм")).toHaveValue("1h");
  fireEvent.change(screen.getByLabelText("Таймфрейм"), { target: { value: "15m" } });
  await userEvent.click(screen.getByRole("button", { name: "Перейти" }));
  const timeframe = "15m" as ChartTimeframe;
  expect(await screen.findByLabelText("Chart URL")).toHaveTextContent(setupChartPath(42, timeframe, setupChartWindow(atUnix, timeframe)));
  expect(localStorage.getItem("trade-setups-setup-chart-timeframe")).toBe("15m");
  expect(fetch).toHaveBeenCalledTimes(1);
});
