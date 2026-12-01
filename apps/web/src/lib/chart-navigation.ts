import { MAX_VISIBLE_BUCKETS, bucketAt, bucketDistance, shiftBucket, type ChartRange, type ChartTimeframe } from "./chart-api";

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

/** Scale the full (inclusive) logical span, retaining a fractional, not snapped, anchor. */
export function zoomLogicalRange(range: ChartRange, factor: number, anchor = range.to): ChartRange {
  const count = range.to - range.from + 1;
  const nextCount = Math.max(2, Math.min(MAX_VISIBLE_BUCKETS, count * factor));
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
