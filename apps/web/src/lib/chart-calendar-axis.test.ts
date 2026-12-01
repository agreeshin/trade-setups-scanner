import { describe, expect, it } from "vitest";
import { ChartCalendarAxis } from "./chart-calendar-axis";
import type { InternalHorzScaleItem, Mutable, TimeScalePoint, TickMarkWeightValue } from "lightweight-charts";

const at = (iso: string): number => Date.parse(iso) / 1000;
const point = (time: number): Mutable<TimeScalePoint> => ({ time: time as unknown as InternalHorzScaleItem, originalTime: time, timeWeight: 0 as TickMarkWeightValue });
const points = (times: number[]): Mutable<TimeScalePoint>[] => times.map(point);
const weights = (axis: ChartCalendarAxis, values: Mutable<TimeScalePoint>[], startIndex = 0): number[] => {
  axis.fillWeightsForPoints(values, startIndex);
  return values.map((point) => point.timeWeight);
};

describe("IANA calendar tick weights", () => {
  it("uses local calendar boundaries rather than UTC hour/day/month/year", () => {
    const axis = new ChartCalendarAxis("1m", "Asia/Yekaterinburg");
    const values = points([
      at("2023-12-31T18:59:00Z"), at("2023-12-31T19:00:00Z"),
      at("2023-12-31T19:01:00Z"), at("2023-12-31T19:02:00Z"),
    ]);
    expect(weights(axis, values)).toEqual([20, 70, 20, 20]);
    expect(axis.maxTickMarkWeight([])).toBe(30);
  });

  it("uses local day for hourly, month for daily and year for monthly accents", () => {
    const hourly = points([at("2024-01-01T04:00:00Z"), at("2024-01-01T05:00:00Z")]);
    expect(weights(new ChartCalendarAxis("1h", "Asia/Yekaterinburg"), hourly)).toEqual([30, 30]);
    expect(new ChartCalendarAxis("1h", "Asia/Yekaterinburg").maxTickMarkWeight([])).toBe(50);

    const daily = points([at("2024-01-31T00:00:00Z"), at("2024-02-01T00:00:00Z")]);
    expect(weights(new ChartCalendarAxis("1d", "UTC"), daily)).toEqual([50, 60]);
    expect(weights(new ChartCalendarAxis("1d", "Asia/Yekaterinburg"), daily)).toEqual([50, 60]);
    expect(new ChartCalendarAxis("1d", "Asia/Yekaterinburg").maxTickMarkWeight([])).toBe(60);

    const monthly = points([at("2023-12-01T00:00:00Z"), at("2024-01-01T00:00:00Z")]);
    expect(weights(new ChartCalendarAxis("1M", "UTC"), monthly)).toEqual([60, 70]);
    expect(weights(new ChartCalendarAxis("1M", "Pacific/Honolulu"), monthly)).toEqual([60, 60]);
    expect(new ChartCalendarAxis("1M", "Pacific/Honolulu").maxTickMarkWeight([])).toBe(70);
  });

  it("marks the actual local hour in zones with a non-integral UTC offset", () => {
    const axis = new ChartCalendarAxis("1m", "Asia/Kathmandu");
    const values = points([at("2024-01-02T17:14:00Z"), at("2024-01-02T17:15:00Z"), at("2024-01-02T17:16:00Z")]);
    expect(weights(axis, values)).toEqual([20, 30, 20]);
  });

  it("handles DST folds, gaps and first/prepend/append calculations without changing timestamps", () => {
    const axis = new ChartCalendarAxis("1m", "Europe/Berlin");
    const original = [at("2024-10-26T21:59:00Z"), at("2024-10-26T22:00:00Z"), at("2024-10-26T22:30:00Z")];
    const values = points(original);
    weights(axis, values);
    expect(values.map((point) => point.originalTime)).toEqual(original);
    expect(values.map((point) => point.timeWeight)).toEqual([21, 50, 22]);

    values.unshift(point(at("2024-10-26T21:30:00Z")));
    weights(axis, values);
    expect(values.map((point) => point.timeWeight)).toEqual([22, 21, 50, 22]);
    expect(values.slice(1).map((point) => point.originalTime)).toEqual(original);

    values.push(point(at("2024-10-26T23:00:00Z")));
    weights(axis, values, values.length - 1);
    expect(values.at(-1)!.timeWeight).toBe(30);
    expect(values.map((point) => point.originalTime)).toEqual([...original.slice(0, 0), at("2024-10-26T21:30:00Z"), ...original, at("2024-10-26T23:00:00Z")]);

    const gap = points([at("2024-03-31T00:30:00Z"), at("2024-03-31T01:30:00Z")]);
    expect(weights(axis, gap)).toEqual([30, 30]);
  });

  it("recomputes existing weights after a timezone change and leaves same-zone calls inert", () => {
    const axis = new ChartCalendarAxis("1m", "UTC");
    const values = points([at("2024-01-01T23:59:00Z"), at("2024-01-02T00:00:00Z")]);
    expect(weights(axis, values)).toEqual([20, 50]);
    expect(axis.setTimezone("UTC")).toBe(false);
    expect(axis.setTimezone("Asia/Yekaterinburg")).toBe(true);
    expect(weights(axis, values)).toEqual([20, 30]);
    expect(values.map((point) => point.originalTime)).toEqual([at("2024-01-01T23:59:00Z"), at("2024-01-02T00:00:00Z")]);
  });
});
