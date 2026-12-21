/** Pure aggregation of ordered, unique, canonical CLOSED 1m candles. */
export const TIMEFRAMES = Object.freeze([
  "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
] as const);

export type Timeframe = (typeof TIMEFRAMES)[number];

export interface BucketBounds {
  readonly openTimeUnix: number;
  readonly endTimeUnix: number;
}

export interface CandleValues {
  readonly open: string;
  readonly high: string;
  readonly low: string;
  readonly close: string;
  readonly volume: string;
  readonly quoteTurnover: string;
}

/** Unix seconds, not milliseconds; CandleRow is structurally compatible. */
export interface MinuteCandle extends CandleValues {
  readonly openTimeUnix: number;
}

/**
 * Versioned JSON checkpoint, owned by one bucket/stream. No minute history,
 * Dates, BigInts, caches or external resources are retained. Decimal strings
 * are canonical (no redundant leading/trailing zeroes). At most six bounded
 * strings are retained, including sums up to 260 characters for a full month.
 * Callers must not mutate this state or its nested candle; addMinute is immutable.
 */
export interface Accumulator extends BucketBounds {
  readonly version: 1;
  readonly timeframe: Timeframe;
  readonly expectedMinutes: number;
  readonly observedMinutes: number;
  readonly firstMinuteOpenTimeUnix: number | null;
  readonly lastMinuteOpenTimeUnix: number | null;
  /** Exclusive real prefix from bucket open, or null if its first minute is absent. */
  readonly dataThroughUnix: number | null;
  /** First closed minute that reached the retained high/low; absent in legacy checkpoints. */
  readonly highTimeUnix?: number | null;
  readonly lowTimeUnix?: number | null;
  readonly candle: CandleValues | null;
}

export type IncompleteReason =
  | "no_real_minutes"
  | "missing_first_minute"
  | "missing_last_minute"
  | "missing_internal_minutes";

export interface AggregateProjection extends BucketBounds {
  readonly timeframe: Timeframe;
  readonly timeClosed: boolean;
  /** Coverage of the ENTIRE bucket, independently of timeClosed. */
  readonly complete: boolean;
  readonly expectedMinutes: number;
  readonly observedMinutes: number;
  readonly missingMinutes: number;
  readonly firstMinuteOpenTimeUnix: number | null;
  readonly lastMinuteOpenTimeUnix: number | null;
  readonly dataThroughUnix: number | null;
  readonly highTimeUnix: number | null;
  readonly lowTimeUnix: number | null;
  readonly incompleteReasons: readonly IncompleteReason[];
  /** Null means coverage only: never fabricate an empty/zero/flat OHLCV candle. */
  readonly candle: CandleValues | null;
}

export type AggregationInvariantCode =
  | "invalid_timeframe" | "invalid_timestamp" | "invalid_decimal" | "invalid_ohlc"
  | "invalid_accumulator" | "out_of_bucket" | "non_increasing_minute"
  | "future_minute" | "bucket_not_closed";

export class AggregationInvariantError extends Error {
  constructor(readonly code: AggregationInvariantCode, detail: string) {
    super(`aggregation ${code}: ${detail}`);
    this.name = "AggregationInvariantError";
  }
}

const MINUTE = 60;
const DAY = 86_400;
const WEEK = 7 * DAY;
const MONDAY_ANCHOR = 4 * DAY; // 1970-01-05 00:00 UTC.
const MAX_INPUT_DECIMAL_LENGTH = 128; // Same accepted bound as the Bybit normalizer.
// 128 integer digits + 5 carry digits (44640 minutes) + dot + 126 fraction digits.
const MAX_SUM_DECIMAL_LENGTH = 260;
const FIXED_SECONDS: Readonly<Record<Exclude<Timeframe, "1w" | "1M">, number>> = {
  "2m": 120, "5m": 300, "10m": 600, "15m": 900, "30m": 1800,
  "1h": 3600, "2h": 7200, "4h": 14400, "1d": DAY,
};

function requireInvariant(condition: boolean, code: AggregationInvariantCode, detail: string): asserts condition {
  if (!condition) throw new AggregationInvariantError(code, detail);
}

function assertUnix(value: number): void {
  requireInvariant(Number.isSafeInteger(value) && Math.abs(value) <= 8_640_000_000_000,
    "invalid_timestamp", "expected representable integer Unix seconds");
}

function assertMinute(value: number): void {
  assertUnix(value);
  requireInvariant(value % MINUTE === 0, "invalid_timestamp", "expected UTC minute alignment");
}

/** Containing half-open UTC bucket; accepts any integer second within it. */
export function bucketBounds(timeframe: Timeframe, openTimeUnix: number): BucketBounds {
  requireInvariant(TIMEFRAMES.includes(timeframe), "invalid_timeframe", "unsupported timeframe");
  assertUnix(openTimeUnix);
  let open: number;
  let end: number;
  if (timeframe === "1M") {
    const start = new Date(openTimeUnix * 1000);
    start.setUTCDate(1);
    start.setUTCHours(0, 0, 0, 0);
    const next = new Date(start.getTime());
    next.setUTCMonth(next.getUTCMonth() + 1);
    open = start.getTime() / 1000;
    end = next.getTime() / 1000;
  } else if (timeframe === "1w") {
    open = Math.floor((openTimeUnix - MONDAY_ANCHOR) / WEEK) * WEEK + MONDAY_ANCHOR;
    end = open + WEEK;
  } else {
    const seconds = FIXED_SECONDS[timeframe];
    open = Math.floor(openTimeUnix / seconds) * seconds;
    end = open + seconds;
  }
  assertUnix(open);
  assertUnix(end);
  return { openTimeUnix: open, endTimeUnix: end };
}

export function createAccumulator(timeframe: Timeframe, openTimeUnix: number): Accumulator {
  const bounds = bucketBounds(timeframe, openTimeUnix);
  return {
    version: 1, timeframe, ...bounds,
    expectedMinutes: (bounds.endTimeUnix - bounds.openTimeUnix) / MINUTE,
    observedMinutes: 0,
    firstMinuteOpenTimeUnix: null, lastMinuteOpenTimeUnix: null, dataThroughUnix: null,
    highTimeUnix: null, lowTimeUnix: null,
    candle: null,
  };
}

interface Decimal { readonly units: bigint; readonly scale: number }
type ParsedValues = { readonly [K in keyof CandleValues]: Decimal };

function decimal(value: string, field: keyof CandleValues, maxLength: number): Decimal {
  requireInvariant(typeof value === "string" && value.length <= maxLength && /^\d+(?:\.\d+)?$/.exec(value)?.[0] === value,
    "invalid_decimal", `invalid ${field}`);
  const point = value.indexOf(".");
  return point < 0 ? { units: BigInt(value), scale: 0 }
    : { units: BigInt(value.slice(0, point) + value.slice(point + 1)), scale: value.length - point - 1 };
}

function scaledUnits(value: Decimal, scale: number): bigint {
  return value.units * 10n ** BigInt(scale - value.scale);
}

function compare(left: Decimal, right: Decimal): number {
  const scale = Math.max(left.scale, right.scale);
  const a = scaledUnits(left, scale);
  const b = scaledUnits(right, scale);
  return a < b ? -1 : a > b ? 1 : 0;
}

function render(value: Decimal): string {
  if (value.units === 0n) return "0";
  const digits = value.units.toString().padStart(value.scale + 1, "0");
  if (!value.scale) return digits;
  return `${digits.slice(0, -value.scale)}.${digits.slice(-value.scale)}`.replace(/0+$/, "").replace(/\.$/, "");
}

function sum(left: Decimal, right: Decimal): string {
  const scale = Math.max(left.scale, right.scale);
  return render({ units: scaledUnits(left, scale) + scaledUnits(right, scale), scale });
}

function parseValues(values: CandleValues, summed = false): ParsedValues {
  const parsed: ParsedValues = {
    open: decimal(values.open, "open", MAX_INPUT_DECIMAL_LENGTH),
    high: decimal(values.high, "high", MAX_INPUT_DECIMAL_LENGTH),
    low: decimal(values.low, "low", MAX_INPUT_DECIMAL_LENGTH),
    close: decimal(values.close, "close", MAX_INPUT_DECIMAL_LENGTH),
    volume: decimal(values.volume, "volume", summed ? MAX_SUM_DECIMAL_LENGTH : MAX_INPUT_DECIMAL_LENGTH),
    quoteTurnover: decimal(values.quoteTurnover, "quoteTurnover", summed ? MAX_SUM_DECIMAL_LENGTH : MAX_INPUT_DECIMAL_LENGTH),
  };
  requireInvariant(compare(parsed.low, parsed.open) <= 0 && compare(parsed.low, parsed.close) <= 0
    && compare(parsed.high, parsed.open) >= 0 && compare(parsed.high, parsed.close) >= 0,
  "invalid_ohlc", "open and close must lie within low/high");
  return parsed;
}

/** Also checks restored JSON checkpoints rather than trusting a TypeScript cast. */
function validateAccumulator(state: Accumulator): ParsedValues | null {
  requireInvariant(state.version === 1, "invalid_accumulator", "unsupported checkpoint version");
  const bounds = bucketBounds(state.timeframe, state.openTimeUnix);
  requireInvariant(bounds.openTimeUnix === state.openTimeUnix && bounds.endTimeUnix === state.endTimeUnix
    && state.expectedMinutes === (bounds.endTimeUnix - bounds.openTimeUnix) / MINUTE,
  "invalid_accumulator", "bucket bounds/count mismatch");
  requireInvariant(Number.isSafeInteger(state.observedMinutes) && state.observedMinutes >= 0
    && state.observedMinutes <= state.expectedMinutes, "invalid_accumulator", "invalid observed count");
  if (state.observedMinutes === 0) {
    requireInvariant(state.candle === null && state.firstMinuteOpenTimeUnix === null
      && state.lastMinuteOpenTimeUnix === null && state.dataThroughUnix === null
      && (state.highTimeUnix === null || state.highTimeUnix === undefined)
      && (state.lowTimeUnix === null || state.lowTimeUnix === undefined),
    "invalid_accumulator", "empty bucket must not contain a candle or timestamps");
    return null;
  }
  const first = state.firstMinuteOpenTimeUnix;
  const last = state.lastMinuteOpenTimeUnix;
  requireInvariant(first !== null && last !== null && state.candle !== null,
    "invalid_accumulator", "nonempty bucket requires a candle and first/last timestamps");
  assertMinute(first);
  assertMinute(last);
  const span = (last - first) / MINUTE + 1;
  requireInvariant(first >= state.openTimeUnix && last < state.endTimeUnix && first <= last
    && state.observedMinutes <= span && (state.observedMinutes !== 1 || first === last),
  "invalid_accumulator", "invalid first/last/count");
  if (first !== state.openTimeUnix) {
    requireInvariant(state.dataThroughUnix === null, "invalid_accumulator", "missing opening minute has no real prefix");
  } else {
    const through = state.dataThroughUnix;
    requireInvariant(through !== null, "invalid_accumulator", "opening minute requires a real prefix");
    assertMinute(through);
    const prefixCount = (through - first) / MINUTE;
    requireInvariant(prefixCount >= 1 && prefixCount <= state.observedMinutes
      && (state.observedMinutes === span ? through === last + MINUTE
        : through < last && prefixCount < state.observedMinutes),
    "invalid_accumulator", "invalid continuous real prefix");
  }
  const parsed = parseValues(state.candle, true);
  for (const at of [state.highTimeUnix, state.lowTimeUnix]) if (at !== null && at !== undefined) {
    assertMinute(at);
    requireInvariant(at >= first && at <= last, "invalid_accumulator", "extreme time must be an observed minute");
  }
  for (const field of ["volume", "quoteTurnover"] as const) {
    // A restored scalar must obey the same budget as a sum of accepted inputs,
    // not merely fit the combined string-length bound with an impossible scale.
    const value = parsed[field];
    requireInvariant(value.scale <= 126 && value.units.toString().length - value.scale <= 133,
      "invalid_accumulator", "summed decimal exceeds input/month precision budget");
  }
  return parsed;
}

/**
 * Returns a NEW checkpoint; does not mutate state or retain input references.
 * Only ordered unique real minutes from this bucket are accepted. At rollover,
 * project/finalize the old state and createAccumulator for the next bucket.
 * Late fills require a bounded canonical rebuild by the owning runtime, never
 * additive correction here. no_trade/lifecycle metadata cannot add real minutes.
 */
export function addMinute(state: Accumulator, candle: MinuteCandle): Accumulator {
  const previous = validateAccumulator(state);
  assertMinute(candle.openTimeUnix);
  requireInvariant(candle.openTimeUnix >= state.openTimeUnix && candle.openTimeUnix < state.endTimeUnix,
    "out_of_bucket", "roll over or rebuild the containing bucket before adding");
  requireInvariant(state.lastMinuteOpenTimeUnix === null || candle.openTimeUnix > state.lastMinuteOpenTimeUnix,
    "non_increasing_minute", "duplicate or out-of-order canonical minute");
  const incoming = parseValues(candle);
  const replacesHigh = previous === null || compare(previous.high, incoming.high) < 0;
  const replacesLow = previous === null || compare(previous.low, incoming.low) > 0;
  const values: CandleValues = {
    open: previous ? state.candle!.open : render(incoming.open),
    high: previous && compare(previous.high, incoming.high) >= 0 ? state.candle!.high : render(incoming.high),
    low: previous && compare(previous.low, incoming.low) <= 0 ? state.candle!.low : render(incoming.low),
    close: render(incoming.close),
    volume: previous ? sum(previous.volume, incoming.volume) : render(incoming.volume),
    quoteTurnover: previous ? sum(previous.quoteTurnover, incoming.quoteTurnover) : render(incoming.quoteTurnover),
  };
  const extendsPrefix = state.observedMinutes === 0
    ? candle.openTimeUnix === state.openTimeUnix : candle.openTimeUnix === state.dataThroughUnix;
  return {
    ...state, observedMinutes: state.observedMinutes + 1,
    firstMinuteOpenTimeUnix: state.firstMinuteOpenTimeUnix ?? candle.openTimeUnix,
    lastMinuteOpenTimeUnix: candle.openTimeUnix,
    dataThroughUnix: extendsPrefix ? candle.openTimeUnix + MINUTE : state.dataThroughUnix,
    highTimeUnix: replacesHigh ? candle.openTimeUnix : state.highTimeUnix ?? null,
    lowTimeUnix: replacesLow ? candle.openTimeUnix : state.lowTimeUnix ?? null,
    candle: values,
  };
}

/**
 * Pure projection at an explicit clock/cutoff. It never scans or repairs data.
 * Does not reconstruct a past cutoff: consumed minutes must already be closed
 * by nowUnix. Runtime supplies no_trade/lifecycle reasons and provenance/lag
 * separately; these never shrink expectedMinutes or certify real completeness.
 */
export function project(state: Accumulator, nowUnix: number): AggregateProjection {
  validateAccumulator(state);
  assertUnix(nowUnix);
  requireInvariant(state.lastMinuteOpenTimeUnix === null || state.lastMinuteOpenTimeUnix + MINUTE <= nowUnix,
    "future_minute", "projection cutoff precedes the last consumed minute close");
  const incompleteReasons: IncompleteReason[] = [];
  if (!state.observedMinutes) {
    incompleteReasons.push("no_real_minutes");
  } else {
    if (state.firstMinuteOpenTimeUnix !== state.openTimeUnix) incompleteReasons.push("missing_first_minute");
    if (state.lastMinuteOpenTimeUnix !== state.endTimeUnix - MINUTE) incompleteReasons.push("missing_last_minute");
    const span = (state.lastMinuteOpenTimeUnix! - state.firstMinuteOpenTimeUnix!) / MINUTE + 1;
    if (state.observedMinutes < span) incompleteReasons.push("missing_internal_minutes");
  }
  return {
    timeframe: state.timeframe, openTimeUnix: state.openTimeUnix, endTimeUnix: state.endTimeUnix,
    timeClosed: nowUnix >= state.endTimeUnix,
    complete: state.observedMinutes === state.expectedMinutes,
    expectedMinutes: state.expectedMinutes, observedMinutes: state.observedMinutes,
    missingMinutes: state.expectedMinutes - state.observedMinutes,
    firstMinuteOpenTimeUnix: state.firstMinuteOpenTimeUnix, lastMinuteOpenTimeUnix: state.lastMinuteOpenTimeUnix,
    dataThroughUnix: state.dataThroughUnix, highTimeUnix: state.highTimeUnix ?? null, lowTimeUnix: state.lowTimeUnix ?? null, incompleteReasons,
    candle: state.candle === null ? null : { ...state.candle },
  };
}

/** Closed-by-time projection; incomplete/empty buckets remain incomplete/empty. */
export function finalize(state: Accumulator, nowUnix: number): AggregateProjection {
  const result = project(state, nowUnix);
  requireInvariant(result.timeClosed, "bucket_not_closed", "cannot finalize before bucket end");
  return result;
}
