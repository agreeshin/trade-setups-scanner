import { bucketAt, bucketDistance, shiftBucket, type ChartRange, type ChartTimeframe } from "./chart-api";

export interface ChartPriceRange { min: number; max: number }
export interface ChartView extends ChartRange { priceRange: ChartPriceRange | null }

/** Fractional coordinates interpolate inside the actual UTC bucket, including calendar months. */
export function logicalAtTime(time: number, origin: number, timeframe: ChartTimeframe): number {
  const bucket = bucketAt(time, timeframe);
  return bucketDistance(origin, bucket, timeframe) + (time - bucket) / (shiftBucket(bucket, timeframe, 1) - bucket);
}
export function timeAtLogical(logical: number, origin: number, timeframe: ChartTimeframe): number {
  const index = Math.floor(logical);
  const bucket = shiftBucket(origin, timeframe, index);
  return bucket + (logical - index) * (shiftBucket(bucket, timeframe, 1) - bucket);
}

/** The engine's logical right endpoint is inclusive; persisted UTC windows are [from,to). */
export function viewToLogical(view: ChartRange, origin: number, timeframe: ChartTimeframe): ChartRange {
  return { from: logicalAtTime(view.from, origin, timeframe), to: logicalAtTime(view.to, origin, timeframe) - 1 };
}
export function logicalToView(range: ChartRange, origin: number, timeframe: ChartTimeframe): ChartRange {
  return { from: timeAtLogical(range.from, origin, timeframe), to: timeAtLogical(range.to + 1, origin, timeframe) };
}

/** Use the chart's default six-pixel spacing for a fresh screen, not the cache capacity. */
export function screenBuckets(width: number): number {
  return Math.max(2, Math.min(1000, Math.floor(width / 6)));
}

/** Preserve price span and center the inclusive engine range, not the API window. */
export function magnifiedView(view: ChartView, source: ChartTimeframe, target: ChartTimeframe, time: number, price: number, capacity = Infinity): ChartView | undefined {
  if (!view.priceRange || !Number.isFinite(time) || !Number.isFinite(price)) return;
  const visible = viewToLogical(view, bucketAt(view.from, source), source);
  const origin = bucketAt(time, target);
  const center = logicalAtTime(time, origin, target);
  const radius = Math.min(Math.max(0.5, (visible.to - visible.from) / 2), (capacity - 1) / 2,
    center - logicalAtTime(0, origin, target), logicalAtTime(4_102_444_800, origin, target) - 1 - center);
  if (!Number.isFinite(radius) || radius < 0.5) return;
  const range = logicalToView({ from: center - radius, to: center + radius }, origin, target);
  const half = view.priceRange.max / 2 - view.priceRange.min / 2;
  const min = price - half; const max = price + half;
  if (!Number.isFinite(min) || !Number.isFinite(max) || min >= max) return;
  // Round outward on opposite sides at half seconds to preserve an integer anchor.
  return { from: -Math.round(-range.from), to: Math.round(range.to), priceRange: { min, max } };
}

/** Scale the full (inclusive) logical span, retaining a fractional, not snapped, anchor. */
export function zoomLogicalRange(range: ChartRange, factor: number, anchor = range.to): ChartRange {
  const count = range.to - range.from + 1;
  const nextCount = Math.max(2, count * factor);
  const to = anchor + (range.to - anchor) * nextCount / count;
  return { from: to - nextCount + 1, to };
}

export function centeredPriceRange(range: ChartPriceRange, deltaY: number, height: number): ChartPriceRange {
  const center = range.min / 2 + range.max / 2;
  const half = (range.max - range.min) / 2 * Math.exp(Math.max(-10, Math.min(10, deltaY / Math.max(1, height) * 2)));
  return { min: center - half, max: center + half };
}

/** Align only API reads, not the fractional viewport/zoom anchor. */
export function chartRequestRange(view: ChartRange, timeframe: ChartTimeframe): ChartRange | undefined {
  const minimum = timeframe === "1w" ? 345600 : 0;
  const from = Math.max(minimum, bucketAt(view.from, timeframe));
  const endBucket = bucketAt(view.to, timeframe);
  const to = Math.min(bucketAt(4_102_444_800, timeframe), view.to > endBucket ? shiftBucket(endBucket, timeframe, 1) : endBucket);
  return from < to ? { from, to } : undefined;
}
