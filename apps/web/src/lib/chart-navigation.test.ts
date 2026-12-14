import { describe, expect, it } from "vitest";
import { shiftBucket } from "./chart-api";
import { centeredPriceRange, chartRequestRange, logicalAtTime, logicalToView, magnifiedView, timeAtLogical, viewToLogical, zoomLogicalRange } from "./chart-navigation";

describe("chart navigation coordinates", () => {
  it("centers a fractional February anchor across unequal calendar months and bounds very wide windows", () => {
    const origin = Date.UTC(2024, 1, 1) / 1000;
    const time = origin + 14.5 * 86400;
    const viewport = { from: origin, to: origin + 5 * 60, priceRange: { min: 10, max: 20 } };
    const view = magnifiedView(viewport, "1m", "1M", time, 30)!;
    expect(viewToLogical(view, origin, "1M")).toEqual({ from: -1.5, to: 2.5 });
    expect(view.priceRange).toEqual({ min: 25, max: 35 });
    const wide = magnifiedView({ ...viewport, from: 0 }, "1m", "1M", time, 30)!;
    expect(wide.from).toBeGreaterThanOrEqual(0); expect(wide.to).toBeLessThanOrEqual(4102444800);
    const range = viewToLogical(wide, origin, "1M");
    expect((range.from + range.to) / 2).toBeCloseTo(0.5);
  });
  it("round-trips inclusive fractional logical endpoints through an exclusive UTC window", () => {
    const logical = { from: -24.375, to: 199.125 };
    const view = logicalToView(logical, 120_000, "1m");
    expect(viewToLogical(view, 120_000, "1m")).toEqual(logical);
    expect(chartRequestRange(view, "1m")).toEqual({ from: 118_500, to: 132_060 });
  });

  it("interpolates actual UTC calendar months, also to the left of the origin", () => {
    const january = Date.UTC(2024, 0, 1) / 1000;
    const february = shiftBucket(january, "1M", 1); const march = shiftBucket(january, "1M", 2);
    const halfway = february + (march - february) / 2;
    expect(logicalAtTime(halfway, january, "1M")).toBe(1.5);
    expect(timeAtLogical(1.5, january, "1M")).toBe(halfway);
    expect(logicalAtTime(timeAtLogical(-1.25, january, "1M"), january, "1M")).toBe(-1.25);
  });

  it("keeps the right endpoint without Ctrl and a fractional anchor with Ctrl, including the zoom limit", () => {
    const range = { from: -100.25, to: 99.75 };
    const plain = zoomLogicalRange(range, 1.5);
    expect(plain.to).toBe(range.to);
    const anchor = 3.125;
    const cursor = zoomLogicalRange(range, 2, anchor);
    expect((cursor.to - anchor) / (cursor.to - cursor.from + 1)).toBeCloseTo((range.to - anchor) / (range.to - range.from + 1));
    const limited = zoomLogicalRange(range, 100, anchor);
    expect(limited.to - limited.from + 1).toBe(20100);
    expect((limited.to - anchor) / 20100).toBeCloseTo((range.to - anchor) / (range.to - range.from + 1));
    expect(zoomLogicalRange(range, 0.0001).to - zoomLogicalRange(range, 0.0001).from + 1).toBe(2);
  });

  it("scales manual Y symmetrically from its starting price center, not cursor position", () => {
    const range = centeredPriceRange({ min: -5, max: 15 }, 100, 500);
    expect((range.min + range.max) / 2).toBeCloseTo(5);
    expect(range.max - range.min).toBeCloseTo(20 * Math.exp(0.4));
  });

  it("aligns reads outward, retains exact aligned exclusive ends, and bounds the server date domain", () => {
    expect(chartRequestRange({ from: 120_001, to: 120_119 }, "1m")).toEqual({ from: 120_000, to: 120_120 });
    expect(chartRequestRange({ from: 120_000, to: 120_120 }, "1m")).toEqual({ from: 120_000, to: 120_120 });
    expect(chartRequestRange({ from: -1000, to: 61 }, "1m")).toEqual({ from: 0, to: 120 });
    expect(chartRequestRange({ from: -1000, to: -1 }, "1m")).toBeUndefined();
    expect(chartRequestRange({ from: 0, to: 500_000 }, "1w")).toEqual({ from: 345_600, to: 950_400 });
  });
});
