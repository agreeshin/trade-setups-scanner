import { afterEach, expect, it, vi } from "vitest";
import { bucketAt, bucketDistance, type ChartTimeframe } from "./chart-api";
import { readStoredSetupChartTimeframe, setupChartPath, setupChartWindow, storeSetupChartTimeframe } from "./setup-chart-navigation";

afterEach(() => { localStorage.clear(); vi.restoreAllMocks(); });

it.each(["1m", "5m", "1h", "1d", "1w", "1M"] as const)("centers a bounded setup window on %s", (timeframe: ChartTimeframe) => {
  const at = 1_000_000_123;
  const view = setupChartWindow(at, timeframe);
  const count = timeframe === "1w" ? 260 : timeframe === "1M" ? 60 : 400;
  expect(bucketDistance(view.from, view.to, timeframe)).toBe(count);
  expect(view.to - view.from).toBeLessThanOrEqual(1830 * 86_400);
  expect(at).toBeGreaterThanOrEqual(view.from);
  expect(at).toBeLessThan(view.to);
  expect(bucketDistance(view.from, bucketAt(at, timeframe), timeframe)).toBe(Math.floor(count / 2));
});

it("builds a workspace-target chart link", () => {
  expect(setupChartPath(42, "15m", { from: 300, to: 300 + 400 * 900 })).toBe(
    "/chart?mode=workspace&instrumentId=42&tf=15m&from=300&to=360300",
  );
});

it("stores only supported timeframes and falls back to 1m", () => {
  storeSetupChartTimeframe("4h");
  expect(readStoredSetupChartTimeframe()).toBe("4h");
  localStorage.setItem("trade-setups-setup-chart-timeframe", "99m");
  expect(readStoredSetupChartTimeframe()).toBe("1m");
});
