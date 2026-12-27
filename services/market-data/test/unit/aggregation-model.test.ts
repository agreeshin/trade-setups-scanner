import { describe, expect, it } from "vitest";
import { aggregationPageBudget, CatchupCapacity } from "../../src/aggregation/runtime.js";
import { performance } from "node:perf_hooks";
import {
  TIMEFRAMES, AggregationInvariantError, addMinute, bucketBounds, createAccumulator, finalize, project,
  type Accumulator, type AggregationInvariantCode, type CandleValues, type MinuteCandle, type Timeframe,
} from "../../src/aggregation/model.js";

describe("dedicated catch-up capacity", () => {
  it.each([1, 2, 8, 56, 112])("respects CPU and operator ceilings (%i CPUs)", cpus => {
    const gate = new CatchupCapacity(12, cpus);
    const allowed = Array.from({ length: 16 }, (_, index) => gate.allows(index)).filter(Boolean);
    expect(allowed).toHaveLength(Math.min(12, Math.max(1, cpus - 1)));
    expect(new CatchupCapacity(0, cpus).allows(0)).toBe(false);
  });

  it("backs off on DB or event-loop pressure and recovers once per sample", () => {
    const gate = new CatchupCapacity(4, 8);
    const start = performance.now();
    const base = performance.eventLoopUtilization();
    const count = (ms: number, busy: number, cpus = 8) => [0, 1, 2, 3].filter(index =>
      gate.allows(index, start + ms, cpus, { active: base.active + busy, idle: base.idle + ms - busy, utilization: busy / ms })).length;
    gate.pressure(start);
    expect(count(1100, 100)).toBe(1);
    expect(count(2200, 200)).toBe(2);
    expect(count(3300, 300)).toBe(3);
    expect(count(4400, 1350)).toBe(1);
    expect(count(5500, 1450)).toBe(1);
    expect(count(6600, 1550)).toBe(2);
    expect(count(7700, 1650, 1)).toBe(1);
  });
});

describe("aggregation page memory estimate", () => {
  it("reserves empty calendar buckets and a head even for one source row", () => {
    const page = aggregationPageBudget(1, 1);
    expect(page.bucketBudget).toBe(128);
    expect(page.projections).toBe(129);
    expect(page.estimatedBytes).toBe(2 * 4096 + 129 * 12288);
  });

  it("charges source only once and caps calendar output independently", () => {
    // Must fit the colocated Rust dispatcher's host reserve.
    expect(aggregationPageBudget(5000, TIMEFRAMES.length).estimatedBytes).toBeLessThanOrEqual(149 * 1024 * 1024);
    const all = aggregationPageBudget(1000, TIMEFRAMES.length);
    expect(all.projections).toBe(11011);
    expect(all.estimatedBytes - aggregationPageBudget(1000, 1).estimatedBytes).toBe(10010 * 12288);
    expect(aggregationPageBudget(1500, TIMEFRAMES.length).estimatedBytes - all.estimatedBytes).toBe(500 * 4096);
  });

  it("rejects invalid dimensions and unsafe byte totals", () => {
    for (const size of [0, 1.5, Number.MAX_SAFE_INTEGER]) expect(() => aggregationPageBudget(size, 1)).toThrow(RangeError);
    for (const count of [0, TIMEFRAMES.length + 1]) expect(() => aggregationPageBudget(1, count)).toThrow(RangeError);
  });
});

const MINUTE = 60;
const DAY = 86_400;
const unix = (iso: string) => Date.parse(iso) / 1000;
const BASE = unix("2024-02-29T00:00:00Z");

function minute(openTimeUnix: number, values: Partial<CandleValues> = {}): MinuteCandle {
  return { openTimeUnix, open: "100", high: "102", low: "99", close: "101", volume: "1.5", quoteTurnover: "150.75", ...values };
}

it("keeps first extrema on ties and never invents missing legacy times", () => {
  const first = addMinute(createAccumulator("5m", BASE), minute(BASE));
  const next = minute(BASE + MINUTE, { low: "98" });
  const close = (state: Accumulator) => project([next, ...[2, 3, 4].map(i => minute(BASE + i * MINUTE, { low: "98" }))]
    .reduce(addMinute, state), BASE + 5 * MINUTE);
  expect(close(first)).toMatchObject({ highTimeUnix: BASE, lowTimeUnix: BASE + MINUTE });
  const legacy = { ...first };
  delete legacy.highTimeUnix;
  delete legacy.lowTimeUnix;
  expect(close(legacy)).toMatchObject({ highTimeUnix: null, lowTimeUnix: BASE + MINUTE });
});

function consume(timeframe: Timeframe, times: number[], values: Partial<CandleValues> = {}): Accumulator {
  let state = createAccumulator(timeframe, times[0] ?? BASE);
  for (const at of times) state = addMinute(state, minute(at, values));
  return state;
}

function expectCode(action: () => unknown, code: AggregationInvariantCode): void {
  expect(action).toThrow(AggregationInvariantError);
  try {
    action();
  } catch (error) {
    expect(error).toMatchObject({ code });
  }
}

describe("UTC aggregate buckets", () => {
  it("exports exactly the 11 supported case-sensitive immutable periods", () => {
    expect(TIMEFRAMES).toEqual(["2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"]);
    expect(Object.isFrozen(TIMEFRAMES)).toBe(true);
    expectCode(() => bucketBounds("1m" as Timeframe, BASE), "invalid_timeframe");
    expectCode(() => bucketBounds("1W" as Timeframe, BASE), "invalid_timeframe");
  });

  it.each([
    ["2m", "2024-02-29T13:46:00Z", "2024-02-29T13:48:00Z", 2],
    ["5m", "2024-02-29T13:45:00Z", "2024-02-29T13:50:00Z", 5],
    ["10m", "2024-02-29T13:40:00Z", "2024-02-29T13:50:00Z", 10],
    ["15m", "2024-02-29T13:45:00Z", "2024-02-29T14:00:00Z", 15],
    ["30m", "2024-02-29T13:30:00Z", "2024-02-29T14:00:00Z", 30],
    ["1h", "2024-02-29T13:00:00Z", "2024-02-29T14:00:00Z", 60],
    ["2h", "2024-02-29T12:00:00Z", "2024-02-29T14:00:00Z", 120],
    ["4h", "2024-02-29T12:00:00Z", "2024-02-29T16:00:00Z", 240],
    ["1d", "2024-02-29T00:00:00Z", "2024-03-01T00:00:00Z", 1440],
    ["1w", "2024-02-26T00:00:00Z", "2024-03-04T00:00:00Z", 10080],
    ["1M", "2024-02-01T00:00:00Z", "2024-03-01T00:00:00Z", 41760],
  ] as const)("aligns %s and uses half-open boundaries", (timeframe, start, end, expectedMinutes) => {
    const bounds = { openTimeUnix: unix(start), endTimeUnix: unix(end) };
    expect(bucketBounds(timeframe, unix("2024-02-29T13:47:59Z"))).toEqual(bounds);
    expect(bucketBounds(timeframe, bounds.openTimeUnix)).toEqual(bounds);
    expect(bucketBounds(timeframe, bounds.endTimeUnix - 1)).toEqual(bounds);
    expect(bucketBounds(timeframe, bounds.endTimeUnix).openTimeUnix).toBe(bounds.endTimeUnix);
    expect(createAccumulator(timeframe, unix("2024-02-29T13:47:59Z"))).toMatchObject({ ...bounds, expectedMinutes });
  });

  it.each([
    ["2023-02-15T12:00:00Z", "2023-02-01T00:00:00Z", "2023-03-01T00:00:00Z", 28],
    ["2024-02-29T23:59:59Z", "2024-02-01T00:00:00Z", "2024-03-01T00:00:00Z", 29],
    ["2024-04-30T23:59:59Z", "2024-04-01T00:00:00Z", "2024-05-01T00:00:00Z", 30],
    ["2024-01-31T23:59:59Z", "2024-01-01T00:00:00Z", "2024-02-01T00:00:00Z", 31],
    ["2024-12-31T23:59:59Z", "2024-12-01T00:00:00Z", "2025-01-01T00:00:00Z", 31],
    ["2000-02-29T12:00:00Z", "2000-02-01T00:00:00Z", "2000-03-01T00:00:00Z", 29],
    ["2100-02-28T12:00:00Z", "2100-02-01T00:00:00Z", "2100-03-01T00:00:00Z", 28],
  ])("uses calendar month length at %s", (at, start, end, days) => {
    expect(bucketBounds("1M", unix(at))).toEqual({ openTimeUnix: unix(start), endTimeUnix: unix(end) });
    expect(createAccumulator("1M", unix(at)).expectedMinutes).toBe(days * 1440);
  });

  it("uses Monday UTC across Sunday, new year, and before the Unix epoch", () => {
    expect(bucketBounds("1w", unix("2023-12-31T23:59:59Z"))).toEqual({
      openTimeUnix: unix("2023-12-25T00:00:00Z"), endTimeUnix: unix("2024-01-01T00:00:00Z"),
    });
    expect(bucketBounds("1w", unix("2024-01-01T00:00:00Z"))).toEqual({
      openTimeUnix: unix("2024-01-01T00:00:00Z"), endTimeUnix: unix("2024-01-08T00:00:00Z"),
    });
    expect(bucketBounds("1w", 0)).toEqual({ openTimeUnix: -3 * DAY, endTimeUnix: 4 * DAY });
    expect(bucketBounds("2m", -1)).toEqual({ openTimeUnix: -120, endTimeUnix: 0 });
  });

  it("ignores host timezone and DST, including explicit offset inputs", () => {
    const previous = process.env.TZ;
    try {
      for (const zone of ["UTC", "America/New_York", "Asia/Kathmandu", "Pacific/Auckland"]) {
        process.env.TZ = zone;
        const spring = unix("2024-03-10T03:30:00-04:00");
        const fall = unix("2024-11-03T01:30:00-05:00");
        expect(bucketBounds("1d", spring)).toEqual({ openTimeUnix: unix("2024-03-10T00:00:00Z"), endTimeUnix: unix("2024-03-11T00:00:00Z") });
        expect(bucketBounds("1d", fall).endTimeUnix - bucketBounds("1d", fall).openTimeUnix).toBe(DAY);
        expect(bucketBounds("1w", spring).openTimeUnix).toBe(unix("2024-03-04T00:00:00Z"));
        expect(bucketBounds("1M", fall).endTimeUnix - bucketBounds("1M", fall).openTimeUnix).toBe(30 * DAY);
      }
    } finally {
      if (previous === undefined) delete process.env.TZ;
      else process.env.TZ = previous;
    }
  });

  it.each([NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER, 8_640_000_000_001])("rejects invalid Unix timestamp %s", (at) => {
    expectCode(() => bucketBounds("1M", at), "invalid_timestamp");
  });
});

describe("exact decimal OHLCV", () => {
  it("uses the first real open, last real close, exact extrema and normalized decimal sums", () => {
    const empty = createAccumulator("5m", BASE);
    Object.freeze(empty);
    const firstInput = minute(BASE, { open: "001.2300", high: "2.000", low: "0.9000", close: "1.800", volume: "00.1000", quoteTurnover: "9007199254740993.12345678901234567890" });
    Object.freeze(firstInput);
    const first = addMinute(empty, firstInput);
    Object.freeze(first.candle);
    Object.freeze(first);
    const second = addMinute(first, minute(BASE + MINUTE, {
      open: "1.800", high: "2.0000000000000000000000000000000000000001", low: "0.8999999999999999999999999999999999999999", close: "1.5000",
      volume: "0.2", quoteTurnover: "0.00000000000000000001",
    }));
    expect(second.candle).toEqual({
      open: "1.23", high: "2.0000000000000000000000000000000000000001", low: "0.8999999999999999999999999999999999999999", close: "1.5",
      volume: "0.3", quoteTurnover: "9007199254740993.12345678901234567891",
    });
    expect(empty.observedMinutes).toBe(0);
    expect(first.observedMinutes).toBe(1);
    expect(first.candle?.volume).toBe("0.1");
    expect(second).not.toBe(first);
  });

  it("adds 128-character inputs with mixed maximum integer/fraction scales without rounding or exponent output", () => {
    const large = "9".repeat(128);
    const tiny = `0.${"0".repeat(125)}1`;
    expect(large).toHaveLength(128);
    expect(tiny).toHaveLength(128);
    const at = unix("2024-01-01T00:00:00Z");
    let state = addMinute(createAccumulator("1M", at), minute(at, {
      open: tiny, high: large, low: tiny, close: large, volume: large, quoteTurnover: tiny,
    }));
    state = addMinute(state, minute(at + MINUTE, {
      open: large, high: large, low: tiny, close: tiny, volume: tiny, quoteTurnover: large,
    }));
    const expected = `${large}.${"0".repeat(125)}1`;
    expect(state.candle).toEqual({ open: tiny, high: large, low: tiny, close: tiny, volume: expected, quoteTurnover: expected });
    expect(JSON.parse(JSON.stringify(state))).toEqual(state);
  });

  it("keeps a full 31-day maximum-input monthly sum exact and bounded", () => {
    const at = unix("2024-01-01T00:00:00Z");
    const large = "9".repeat(128);
    const tiny = `0.${"0".repeat(125)}1`;
    let state = createAccumulator("1M", at);
    const count = state.expectedMinutes;
    for (let index = 0; index < count; index += 1) {
      state = addMinute(state, minute(at + index * MINUTE, { volume: large, quoteTurnover: index % 2 ? tiny : large }));
    }
    expect(count).toBe(44640);
    expect(state.candle?.volume).toBe((BigInt(large) * BigInt(count)).toString());
    const half = BigInt(count / 2);
    expect(state.candle?.quoteTurnover).toBe(`${BigInt(large) * half}.${half.toString().padStart(126, "0").replace(/0+$/, "")}`);
    expect(finalize(state, state.endTimeUnix)).toMatchObject({ complete: true, timeClosed: true, dataThroughUnix: state.endTimeUnix });
    expect(JSON.stringify(state).length).toBeLessThan(1500);
    expect(Object.values(state).every((value) => typeof value !== "bigint")).toBe(true);
  }, 15_000);

  it("treats real zero-volume candles as observations rather than missing or fabricated data", () => {
    const state = consume("2m", [BASE, BASE + MINUTE], { open: "1.00", high: "1.0", low: "1", close: "01", volume: "000.000", quoteTurnover: "0.0000" });
    expect(finalize(state, BASE + 120)).toMatchObject({ complete: true, observedMinutes: 2, candle: { open: "1", close: "1", volume: "0", quoteTurnover: "0" } });
  });
});

describe("coverage, projection and immutable checkpoints", () => {
  it("does not fabricate OHLCV for an empty bucket, before or after its end", () => {
    const state = createAccumulator("5m", BASE);
    expect(project(state, BASE + MINUTE)).toMatchObject({
      timeClosed: false, complete: false, expectedMinutes: 5, observedMinutes: 0, missingMinutes: 5,
      firstMinuteOpenTimeUnix: null, lastMinuteOpenTimeUnix: null, dataThroughUnix: null,
      candle: null, incompleteReasons: ["no_real_minutes"],
    });
    expect(finalize(state, BASE + 300)).toMatchObject({ timeClosed: true, complete: false, candle: null, missingMinutes: 5 });
    expectCode(() => finalize(state, BASE + 299), "bucket_not_closed");
  });

  it("separates a growing head, wall-clock closure, last observation and contiguous real prefix", () => {
    let state = consume("5m", [BASE, BASE + MINUTE]);
    expect(project(state, BASE + 120)).toMatchObject({ timeClosed: false, complete: false, observedMinutes: 2, dataThroughUnix: BASE + 120, missingMinutes: 3 });
    state = addMinute(state, minute(BASE + 180));
    state = addMinute(state, minute(BASE + 240));
    expect(finalize(state, BASE + 300)).toMatchObject({
      timeClosed: true, complete: false, expectedMinutes: 5, observedMinutes: 4, missingMinutes: 1,
      dataThroughUnix: BASE + 120, lastMinuteOpenTimeUnix: BASE + 240,
      incompleteReasons: ["missing_internal_minutes"],
    });
  });

  it.each([
    [[1, 2, 3, 4], null, ["missing_first_minute"]],
    [[0, 1, 2, 3], 4, ["missing_last_minute"]],
    [[1, 3], null, ["missing_first_minute", "missing_last_minute", "missing_internal_minutes"]],
  ] as const)("keeps whole-bucket expectations for missing minutes %j", (indices, prefixMinutes, reasons) => {
    const state = consume("5m", indices.map((index) => BASE + index * MINUTE));
    expect(finalize(state, BASE + 300)).toMatchObject({
      expectedMinutes: 5, observedMinutes: indices.length, missingMinutes: 5 - indices.length, complete: false,
      dataThroughUnix: prefixMinutes === null ? null : BASE + prefixMinutes * MINUTE,
      incompleteReasons: reasons,
    });
  });

  it("uses first/last real prices after a missing prefix without shrinking coverage for lifecycle/no_trade", () => {
    // Marker/lifecycle quality belongs to runtime. This model can only count actual candles.
    const state = consume("5m", [BASE + 120, BASE + 180], { open: "10", high: "12", low: "9", close: "11" });
    const result = finalize(state, BASE + 300);
    expect(result).toMatchObject({ expectedMinutes: 5, observedMinutes: 2, missingMinutes: 3, complete: false, dataThroughUnix: null,
      firstMinuteOpenTimeUnix: BASE + 120, lastMinuteOpenTimeUnix: BASE + 180, candle: { open: "10", close: "11" } });
  });

  it("never allows a future consumed close to masquerade as a historical projection", () => {
    const state = consume("2m", [BASE, BASE + MINUTE]);
    expectCode(() => project(state, BASE + 119), "future_minute");
    expect(project(state, BASE + 120)).toMatchObject({ timeClosed: true, complete: true, incompleteReasons: [], dataThroughUnix: BASE + 120 });
    expectCode(() => project(state, NaN), "invalid_timestamp");
  });

  it("requires explicit rollover and can consume all periods from one bounded minute pass", () => {
    const start = unix("2024-01-31T23:55:00Z");
    const states = new Map(TIMEFRAMES.map((timeframe) => [timeframe, createAccumulator(timeframe, start)]));
    const outputs: { timeframe: Timeframe; state: ReturnType<typeof finalize> }[] = [];
    for (let index = 0; index < 15; index += 1) {
      const input = minute(start + index * MINUTE);
      for (const timeframe of TIMEFRAMES) {
        let state = states.get(timeframe)!;
        if (input.openTimeUnix >= state.endTimeUnix) {
          outputs.push({ timeframe, state: finalize(state, input.openTimeUnix) });
          state = createAccumulator(timeframe, input.openTimeUnix);
        }
        states.set(timeframe, addMinute(state, input));
      }
    }
    expect(states.size).toBe(11);
    expect(outputs.some(({ timeframe }) => timeframe === "1M")).toBe(true);
    expect(outputs.find(({ timeframe }) => timeframe === "1M")?.state).toMatchObject({ timeClosed: true, complete: false, observedMinutes: 5 });
    expect(states.get("1M")).toMatchObject({ openTimeUnix: unix("2024-02-01T00:00:00Z"), observedMinutes: 10, dataThroughUnix: unix("2024-02-01T00:10:00Z") });
    expectCode(() => addMinute(createAccumulator("2m", BASE), minute(BASE + 120)), "out_of_bucket");
    expectCode(() => addMinute(createAccumulator("2m", BASE), minute(BASE - MINUTE)), "out_of_bucket");
  });

  it.each(TIMEFRAMES)("resumes serialized chunk checkpoints identically for %s", (timeframe) => {
    const initial = createAccumulator(timeframe, BASE);
    // Include first minute, gaps, tail and decimal scale changes for every period.
    const count = initial.expectedMinutes;
    const indices = [...new Set([0, Math.min(1, count - 1), Math.floor(count / 2), count - 1])].sort((a, b) => a - b);
    const inputs = indices.map((index) => minute(initial.openTimeUnix + index * MINUTE, {
      volume: index % 2 ? "9007199254740993.123456789" : "0.00000000000000000000001",
    }));
    let onePass = initial;
    let resumed = initial;
    for (const [index, input] of inputs.entries()) {
      onePass = addMinute(onePass, input);
      resumed = addMinute(resumed, input);
      if (index % 2 === 0) resumed = JSON.parse(JSON.stringify(resumed)) as Accumulator;
    }
    expect(resumed).toEqual(onePass);
    expect(finalize(resumed, initial.endTimeUnix)).toEqual(finalize(onePass, initial.endTimeUnix));
    expectCode(() => addMinute(resumed, inputs.at(-1)!), "non_increasing_minute");
  });

  it("preserves a missing opening prefix across serialization and later real minutes", () => {
    let state = consume("5m", [BASE + MINUTE]);
    state = JSON.parse(JSON.stringify(state)) as Accumulator;
    state = addMinute(state, minute(BASE + 120));
    expect(state.dataThroughUnix).toBeNull();
    expectCode(() => addMinute(state, minute(BASE)), "non_increasing_minute");
    expect(project(state, BASE + 300).lastMinuteOpenTimeUnix).toBe(BASE + 120);
  });
});

describe("invalid inputs and checkpoints", () => {
  it("rejects duplicates, conflicting repeats, out-of-order and misaligned minutes without changing the state", () => {
    const state = consume("5m", [BASE, BASE + 120]);
    const checkpoint = JSON.stringify(state);
    expectCode(() => addMinute(state, minute(BASE + 120)), "non_increasing_minute");
    expectCode(() => addMinute(state, minute(BASE + 120, { volume: "999" })), "non_increasing_minute");
    expectCode(() => addMinute(state, minute(BASE + MINUTE)), "non_increasing_minute");
    expectCode(() => addMinute(state, minute(BASE + 121)), "invalid_timestamp");
    expectCode(() => addMinute(state, minute(Infinity)), "invalid_timestamp");
    expect(JSON.stringify(state)).toBe(checkpoint);
  });

  it.each(["NaN", "Infinity", "-1", "+1", "1e2", ".2", "2.", " 1", "1\n", "", "9".repeat(129), 1, null])(
    "rejects invalid normalized financial scalar %j", (value) => {
      const state = createAccumulator("2m", BASE);
      expectCode(() => addMinute(state, minute(BASE, { volume: value as string })), "invalid_decimal");
      expect(state.observedMinutes).toBe(0);
    },
  );

  it.each([
    { high: "100", close: "101" }, { low: "101", open: "100" }, { low: "103", high: "102" },
  ])("rejects invalid OHLC envelope %j", (values) => {
    expectCode(() => addMinute(createAccumulator("2m", BASE), minute(BASE, values)), "invalid_ohlc");
  });

  it("rejects corrupt or incompatible restored checkpoint invariants", () => {
    const state = consume("5m", [BASE, BASE + MINUTE]);
    const corrupt: Accumulator[] = [
      { ...state, version: 2 as 1 }, { ...state, expectedMinutes: 2 }, { ...state, endTimeUnix: BASE + 120 },
      { ...state, observedMinutes: 6 }, { ...state, observedMinutes: -1 }, { ...state, observedMinutes: 1.5 },
      { ...state, observedMinutes: 1 }, { ...state, candle: null }, { ...state, firstMinuteOpenTimeUnix: null },
      { ...state, lastMinuteOpenTimeUnix: null }, { ...state, dataThroughUnix: null },
      { ...state, dataThroughUnix: BASE + 300 }, { ...state, lastMinuteOpenTimeUnix: BASE + 300 },
      { ...createAccumulator("5m", BASE), candle: minute(BASE) },
      { ...consume("5m", [BASE + MINUTE]), dataThroughUnix: BASE + 120 },
      { ...state, candle: { ...state.candle!, volume: `0.${"0".repeat(126)}1` } },
    ];
    for (const checkpoint of corrupt) {
      expectCode(() => project(checkpoint, BASE + 300), "invalid_accumulator");
      expectCode(() => addMinute(checkpoint, minute(BASE + 180)), "invalid_accumulator");
    }
  });

  it("projections do not share mutable candle objects with persisted state", () => {
    const state = consume("2m", [BASE]);
    const result = project(state, BASE + MINUTE);
    expect(result.candle).not.toBe(state.candle);
    expect(result.candle).toEqual(state.candle);
  });
});
