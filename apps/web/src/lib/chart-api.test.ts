import { afterEach, describe, expect, it, vi } from "vitest";
import { MAX_CHART_RESPONSE_BUCKETS, bucketAt, bucketDistance, getChartBars, mergeChartRanges, missingChartRanges, shiftBucket } from "./chart-api";

afterEach(() => vi.unstubAllGlobals());
describe("chart UTC bounds and authenticated response contract", () => {
  it("uses real leap/calendar month boundaries and Monday weeks", () => {
    const january = Date.UTC(2024, 0, 1) / 1000;
    const february = shiftBucket(january, "1M", 1);
    const march = shiftBucket(february, "1M", 1);
    expect(march - february).toBe(29 * 86400);
    expect(bucketDistance(january, march, "1M")).toBe(2);
    expect(bucketAt(Date.UTC(2024, 1, 29, 12) / 1000, "1M")).toBe(february);
    expect(new Date(bucketAt(march, "1w") * 1000).getUTCDay()).toBe(1);
  });
  it("subtracts both edge and internal coverage and merges adjacent intervals", () => {
    expect(missingChartRanges({ from: 0, to: 100 }, [{ from: 10, to: 30 }, { from: 40, to: 80 }])).toEqual([{ from: 0, to: 10 }, { from: 30, to: 40 }, { from: 80, to: 100 }]);
    expect(mergeChartRanges([{ from: 20, to: 30 }, { from: 0, to: 20 }])).toEqual([{ from: 0, to: 30 }]);
  });
  it("keeps the server's effective empty bounds instead of inferring candle coverage", async () => {
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ bars: [], from: 120, to: 300, coverage: { status: "observed_only" }, nextCursor: null })))));
    const result = await getChartBars(7, "1m", { from: 120, to: 300 }, new AbortController().signal);
    expect(result).toEqual({ bars: [], range: { from: 120, to: 300 }, coverage: "observed_only" });
  });
  it("deliberately handles no saved history and no closed bucket", async () => {
    for (const status of ["no_saved_history", "no_closed_bucket"]) {
      vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ bars: [], from: null, to: null, coverage: { status }, nextCursor: null })))));
      expect(await getChartBars(7, "1M", undefined, new AbortController().signal)).toEqual({ bars: [], range: undefined, coverage: status });
    }
  });
  it("does not treat a server failure or partial page as empty success", async () => {
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ error: "market_data_unavailable" }), { status: 502 }))));
    await expect(getChartBars(7, "1m", undefined, new AbortController().signal)).rejects.toThrow("HTTP 502 · market_data_unavailable");
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ bars: [], from: 120, to: 300, nextCursor: "more" })))));
    await expect(getChartBars(7, "1m", undefined, new AbortController().signal)).rejects.toThrow("не полностью");
  });
  it("keeps the per-response limit independent from the retained cache budget", async () => {
    const bars = Array.from({ length: MAX_CHART_RESPONSE_BUCKETS + 1 }, (_, index) => ({
      openAt: 60_000 + index * 60, closeAt: 60_060 + index * 60,
      open: "10", high: "12", low: "9", close: "11", volume: "8", turnover: "88",
    }));
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ bars, from: 60_000, to: 60_000 + bars.length * 60, nextCursor: null })))));
    await expect(getChartBars(7, "1m", undefined, new AbortController().signal)).rejects.toThrow("некорректные данные");
  });
});
