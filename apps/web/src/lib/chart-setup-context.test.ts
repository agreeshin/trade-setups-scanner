import { afterEach, describe, expect, it, vi } from "vitest";
import { getChartSetupContext, MAX_SETUP_CONTEXT_BYTES, parseChartContextQuery, parseChartSetupContext, setupChartNavigation } from "./chart-setup-context";
import { chartSetupContextFixture } from "../../test/chart-setup-context-fixture";
import { CHART_TIMEFRAMES, bucketAt, shiftBucket } from "./chart-api";
import { parseChartSavedPosition } from "./chart-saved-position";

afterEach(() => vi.unstubAllGlobals());
describe("simple saved-entry chart navigation", () => {
  it("uses saved outcome entry time without requiring direction, TP/SL geometry or cause explanations, preserving saved data", () => {
    const saved = chartSetupContextFixture(); const at = saved.signalAt + 30 * 300;
    saved.algorithm.id = "another-algorithm"; saved.causes = { status: "unavailable", reason: "not_saved" };
    saved.outcome = { status: "available", value: { status: "unclosed", entryTimeUnix: at } };
    saved.recommendation = { status: "available", value: { recommendedEntryAt: saved.signalAt + 60 } };
    const before = JSON.stringify(saved); const navigation = setupChartNavigation(saved);
    expect(navigation).toMatchObject({ status: "available", at, source: "outcome" });
    if (navigation.status !== "available" || saved.view.status !== "available") throw new Error("fixture");
    expect(navigation.view).toEqual({ timeframe: "5m", from: saved.view.value.from + 30 * 300, to: saved.view.value.to + 30 * 300 });
    expect(navigation.view.from).toBeLessThanOrEqual(at); expect(navigation.view.to).toBeGreaterThan(at);
    expect(JSON.stringify(saved)).toBe(before);
  });
  it.each(["gate_failed", "no_data"])("opens a saved recommended entry for %s without asserting execution or needing a frozen view", (status) => {
    const saved = chartSetupContextFixture(); const at = saved.signalAt + 300;
    saved.view = { status: "unavailable", reason: "not_saved" }; saved.causes = { status: "unavailable", reason: "not_saved" };
    saved.outcome = { status: "available", value: { status, entryTimeUnix: at + 60 } };
    saved.recommendation = { status: "available", value: { recommendedEntryAt: at } };
    expect(setupChartNavigation(saved)).toEqual({ status: "available", at, source: "recommendation", view: { timeframe: "1m", from: bucketAt(at, "1m") - 200 * 60, to: bucketAt(at, "1m") + 200 * 60 } });
  });
  it("uses the existing saved signal-plus-shift semantics for legacy recommendations, never the browser clock or current settings", () => {
    const saved = chartSetupContextFixture(); saved.outcome = { status: "unavailable", reason: "not_saved" };
    saved.recommendation = { status: "available", value: { timeShiftMinutes: 3 } };
    expect(setupChartNavigation(saved)).toMatchObject({ status: "available", at: saved.signalAt + 180, source: "recommendation" });
    saved.recommendation = { status: "unavailable", reason: "not_saved" };
    expect(setupChartNavigation(saved)).toMatchObject({ status: "available", at: saved.signalAt, source: "signal" });
  });
  it("preserves calendar offsets when centering saved month views at the entry month", () => {
    const saved = chartSetupContextFixture(); saved.signalAt = Date.UTC(2024, 1, 15) / 1000;
    saved.view = { status: "available", value: { timeframe: "1M", from: Date.UTC(2024, 0, 1) / 1000, to: Date.UTC(2024, 3, 1) / 1000 } };
    saved.outcome = { status: "available", value: { status: "tp", entryTimeUnix: Date.UTC(2024, 2, 15) / 1000 } };
    expect(setupChartNavigation(saved)).toMatchObject({ status: "available", source: "outcome", view: { timeframe: "1M", from: Date.UTC(2024, 1, 1) / 1000, to: Date.UTC(2024, 4, 1) / 1000 } });
  });
  it.each([{ recommendedEntryAt: -1 }, { recommendedEntryAt: 4_102_444_801 }, { recommendedEntryAt: "123" }, { timeShiftMinutes: -1 }, { timeShiftMinutes: 0.5 }, { timeShiftMinutes: 43_201 }])("rejects malformed saved entry semantics %j rather than inventing another entry", (value) => {
    const saved = chartSetupContextFixture(); saved.outcome = { status: "unavailable", reason: "not_saved" }; saved.recommendation = { status: "available", value };
    expect(setupChartNavigation(saved).status).toBe("unavailable");
  });
  it("bounds local fallback windows at the Unix epoch and rejects an unrepresentable right endpoint", () => {
    const saved = chartSetupContextFixture(); saved.view = { status: "unavailable", reason: "not_saved" };
    saved.outcome = { status: "available", value: { status: "unclosed", entryTimeUnix: 0 } };
    expect(setupChartNavigation(saved)).toMatchObject({ status: "available", at: 0, view: { timeframe: "1m", from: 0, to: 400 * 60 } });
    saved.outcome = { status: "available", value: { status: "unclosed", entryTimeUnix: 4_102_444_800 } };
    expect(setupChartNavigation(saved).status).toBe("unavailable");
  });
});
describe("strict contextual query precedence", () => {
  it("uses only setupId even when other chart parameters are conflicting, repeated or malformed", () => {
    expect(parseChartContextQuery("?setupId=41&instrumentId=1&tf=bad&from=no&to=0&tf=1m")).toEqual({ kind: "setup", setupId: 41 });
    expect(parseChartContextQuery("")).toEqual({ kind: "workspace" });
    expect(parseChartContextQuery("?unknown=1&unknown=2")).toEqual({ kind: "workspace" });
    expect(parseChartContextQuery("?setupId=41&instrumentId=1&instrumentId=2&tf=bad")).toEqual({ kind: "setup", setupId: 41 });
  });
  it.each(["", "0", "-1", "01", "1.1", "1e3", "%2B1", "%2041", "2147483648", "9007199254740992", "41&setupId=42"])("rejects setupId=%s without workspace fallback", (value) => {
    expect(parseChartContextQuery(`?setupId=${value}`)).toMatchObject({ kind: "invalid" });
  });
});
describe("strict direct chart query", () => {
  const query = (patch: Record<string, string> = {}) => `?${new URLSearchParams({ instrumentId: "2", tf: "5m", from: "0", to: "600", ...patch })}`;
  it("preserves exact direct values, zero and max-int32 identity, ignoring unrelated keys", () => {
    expect(parseChartContextQuery(`${query()}&unknown=one&unknown=two`)).toEqual({ kind: "direct", instrumentId: 2, timeframe: "5m", from: 0, to: 600 });
    expect(parseChartContextQuery(query({ instrumentId: "2147483647", tf: "1m", from: "4102444740", to: "4102444800" }))).toEqual({ kind: "direct", instrumentId: 2147483647, timeframe: "1m", from: 4102444740, to: 4102444800 });
  });
  it.each(["instrumentId", "tf", "from", "to"])("requires exactly one %s when any direct field exists", (field) => {
    const partial = new URLSearchParams(query()); partial.delete(field);
    expect(parseChartContextQuery(`?${partial}`)).toMatchObject({ kind: "invalid" });
    expect(parseChartContextQuery(`${query()}&${field}=${new URLSearchParams(query()).get(field)}`)).toMatchObject({ kind: "invalid" });
    expect(parseChartContextQuery(`?${field}=1`)).toMatchObject({ kind: "invalid" });
  });
  it.each(["", "0", "-1", "+1", "01", "1.0", "1e2", " 2", "2147483648", "9007199254740992"])("rejects noncanonical instrument ID %j", (instrumentId) => {
    expect(parseChartContextQuery(query({ instrumentId }))).toMatchObject({ kind: "invalid" });
  });
  it.each(["", "-1", "-0", "+0", "00", "01", "0.0", "1e3", " 0", "NaN", "Infinity", "0x0", "4102444801", "9007199254740992"])("rejects noncanonical or out-of-range UTC second %j on either boundary", (value) => {
    expect(parseChartContextQuery(query({ from: value }))).toMatchObject({ kind: "invalid" });
    expect(parseChartContextQuery(query({ to: value }))).toMatchObject({ kind: "invalid" });
  });
  it.each(["", "3m", "1H", "1mo", " 1m", "1m "])("rejects an unsupported or normalized timeframe %j", (tf) => {
    expect(parseChartContextQuery(query({ tf }))).toMatchObject({ kind: "invalid" });
  });
  it.each(CHART_TIMEFRAMES)("accepts exact single-bucket boundaries for %s", (tf) => {
    const from = tf === "1w" ? 345600 : 0; const to = shiftBucket(from, tf, 1);
    expect(parseChartContextQuery(query({ tf, from: String(from), to: String(to) }))).toEqual({ kind: "direct", instrumentId: 2, timeframe: tf, from, to });
  });
  it("rejects inverted, empty and unaligned fixed-TF ranges without rounding", () => {
    for (const patch of [{ from: "600", to: "300" }, { from: "300", to: "300" }, { from: "1" }, { to: "601" }]) expect(parseChartContextQuery(query(patch))).toMatchObject({ kind: "invalid" });
    expect(parseChartContextQuery(query({ tf: "1w", from: "0", to: "604800" }))).toMatchObject({ kind: "invalid" });
  });
  it("uses real calendar-month boundaries, including leap February, rather than 30-day periods", () => {
    const from = Date.UTC(2024, 1, 1) / 1000; const to = Date.UTC(2024, 2, 1) / 1000;
    expect(to - from).toBe(29 * 86400);
    expect(parseChartContextQuery(query({ tf: "1M", from: String(from), to: String(to) }))).toEqual({ kind: "direct", instrumentId: 2, timeframe: "1M", from, to });
    expect(parseChartContextQuery(query({ tf: "1M", from: String(from), to: String(from + 30 * 86400) }))).toMatchObject({ kind: "invalid" });
  });
  it("enforces the independent inclusive 1000-bucket and 1830-day budgets", () => {
    expect(parseChartContextQuery(query({ tf: "1m", to: String(1000 * 60) }))).toMatchObject({ kind: "direct" });
    expect(parseChartContextQuery(query({ tf: "1m", to: String(1001 * 60) }))).toMatchObject({ kind: "invalid" });
    expect(parseChartContextQuery(query({ tf: "1w", from: "345600", to: String(345600 + 261 * 604800) }))).toMatchObject({ kind: "direct" });
    expect(parseChartContextQuery(query({ tf: "1w", from: "345600", to: String(345600 + 262 * 604800) }))).toMatchObject({ kind: "invalid" });
    const from = Date.UTC(2020, 0, 1) / 1000;
    expect(parseChartContextQuery(query({ tf: "1M", from: String(from), to: String(Date.UTC(2025, 0, 1) / 1000) }))).toMatchObject({ kind: "direct" });
    expect(parseChartContextQuery(query({ tf: "1M", from: String(from), to: String(Date.UTC(2025, 1, 1) / 1000) }))).toMatchObject({ kind: "invalid" });
  });
});
describe("bounded immutable v1 saved context decoder", () => {
  it("preserves every saved recommendation/outcome/parameter/cause value without deriving geometry", () => {
    const saved = chartSetupContextFixture(); expect(parseChartSetupContext(saved, 41)).toEqual(saved);
    expect(parseChartSetupContext(saved, 41).signalAt % 300).not.toBe(0);
  });
  it("accepts explicit unavailable legacy sections and never supplies a current/default view", () => {
    const saved = chartSetupContextFixture(); saved.view = { status: "unavailable", reason: "not_saved" }; saved.algorithm.version = null;
    saved.recommendation = saved.outcome = saved.causes = { status: "unavailable", reason: "not_saved" };
    expect(parseChartSetupContext(saved, 41)).toEqual(saved);
  });
  it.each([
    { version: 2 }, { setupId: 42 }, { instrument: null }, { instrument: { instrumentId: null, exchange: "bybit", category: "linear", symbol: "BTC" } },
    { signalAt: NaN }, { algorithm: { id: "x", version: {}, params: {} } },
    { view: { status: "available", timeframe: "3m", from: 0, to: 300 } },
    { view: { status: "available", timeframe: "5m", from: 1, to: 300 } },
    { view: { status: "available", timeframe: "1m", from: 0, to: 60 * 2001 } },
    { view: { status: "unavailable", reason: "" } }, { outcome: null }, { recommendation: { status: "available" } },
    { causes: { status: "available", value: Array(257).fill(0) } }, { extra: "unversioned" },
  ])("fails closed on malformed fields %j", (patch) => { expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), ...patch }, 41)).toThrow(); });
  it("bounds nested saved JSON instead of retaining arbitrary recursion or non-JSON values", () => {
    let value: unknown = 0; for (let depth = 0; depth < 14; depth += 1) value = { value };
    expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), causes: { status: "available", value } }, 41)).toThrow("структуры");
    expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), causes: { status: "available", value: undefined } }, 41)).toThrow();
  });
  it.each([
    { setupId: 2147483648 }, { instrument: { instrumentId: 2147483648, exchange: "bybit", category: "linear", symbol: "BTC" } },
    { instrument: { instrumentId: 2, exchange: "bybit", category: "linear", symbol: "A".repeat(61) } },
    { instrument: { instrumentId: 2, exchange: "bybit", category: "linear", symbol: "БТК" } },
    { algorithm: { id: "x", version: 1, params: {} } }, { algorithm: { id: "x", version: null, params: null } },
    { algorithm: { id: "x\n", version: null, params: {} } }, { algorithm: { id: "я".repeat(65), version: null, params: {} } },
    { view: { status: "available", timeframe: "5m", from: 1796022000, to: 1796028000 } },
    { view: { status: "available", value: { timeframe: "5m", from: 0, to: 300 } } },
    { view: { status: "available", value: { timeframe: "1m", from: 1795980000, to: 1796040060 } } },
    { view: { status: "available", value: { timeframe: "1w", from: 345600, to: 345600 + 262 * 604800 } } },
  ])("rejects draft shape and out-of-contract backend-v1 values %j", (patch) => { expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), ...patch }, 41)).toThrow(); });
  it("rejects depth nine and UTF-8/control violations inside exact saved JSON", () => {
    let value: unknown = 0; for (let depth = 0; depth < 9; depth += 1) value = { value };
    for (const bad of [value, "я".repeat(2049), "saved\u0000text"]) expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), recommendation: { status: "available", value: { bad } } }, 41)).toThrow();
  });
  it("enforces int32 identities, total response budget, and the independent 1830-day bound", () => {
    expect(MAX_SETUP_CONTEXT_BYTES).toBe(65536); expect(parseChartContextQuery("?setupId=2147483647")).toEqual({ kind: "setup", setupId: 2147483647 });
    expect(() => parseChartSetupContext({ ...chartSetupContextFixture(), setupId: 2147483648 }, 2147483648)).toThrow();
    const saved = chartSetupContextFixture(); const week = bucketAt(saved.signalAt, "1w");
    expect(() => parseChartSetupContext({ ...saved, view: { status: "available", value: { timeframe: "1w", from: week - 262 * 604800, to: week + 604800 } } }, 41)).toThrow("лимит окна");
  });
  it("checks saved cause identity, causality, exact positive decimals and supported fact schema", () => {
    const saved = chartSetupContextFixture(); if (saved.causes.status !== "available" || !Array.isArray(saved.causes.value)) throw new Error("fixture");
    const cause = saved.causes.value[0]; if (!cause || typeof cause !== "object" || Array.isArray(cause)) throw new Error("fixture");
    for (const patch of [{ price: "0" }, { price: "1e2" }, { availableAt: saved.signalAt + 1 }, { anchorAt: saved.signalAt + 1 }, { label: "я".repeat(129) }, { end: { at: 0, price: "12" } }, { extra: true }]) {
      expect(() => parseChartSetupContext({ ...saved, causes: { status: "available", value: [{ ...cause, ...patch }] } }, 41)).toThrow();
    }
    expect(() => parseChartSetupContext({ ...saved, causes: { status: "available", value: [cause, cause] } }, 41)).toThrow();
    expect(() => parseChartSetupContext({ ...saved, recommendation: { status: "available", value: 1 } }, 41)).toThrow();
  });
  it("rejects overlong JSON numeric tokens without touching exact decimal strings", async () => {
    const source = JSON.stringify(chartSetupContextFixture()).replace('"riskReturn":3.5', `"riskReturn":0.${"1".repeat(129)}`);
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(source))));
    await expect(getChartSetupContext(41, new AbortController().signal)).rejects.toThrow("Число");
  });
  it("requests the authenticated same-origin platform context and explains 404", async () => {
    const fetch = vi.fn<(path: string, init?: RequestInit) => Promise<Response>>(() => Promise.resolve(new Response(JSON.stringify(chartSetupContextFixture())))); vi.stubGlobal("fetch", fetch);
    expect(await getChartSetupContext(41, new AbortController().signal)).toEqual(chartSetupContextFixture());
    expect(fetch.mock.calls[0]).toMatchObject(["/v1/chart/setup-context/41", { credentials: "same-origin", redirect: "error", cache: "no-store" }]);
    expect(new Headers(fetch.mock.calls[0]![1]?.headers).get("x-platform-request")).toBe("1");
    fetch.mockResolvedValue(new Response("not found", { status: 404 })); await expect(getChartSetupContext(41, new AbortController().signal)).rejects.toThrow("HTTP 404");
  });
  it("cancels oversized response bodies before JSON parsing", async () => {
    const cancel = vi.fn(); vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(new ReadableStream({ start(controller) { controller.enqueue(new Uint8Array(MAX_SETUP_CONTEXT_BYTES + 1)); }, cancel })))));
    await expect(getChartSetupContext(41, new AbortController().signal)).rejects.toThrow("лимит размера"); expect(cancel).toHaveBeenCalledOnce();
  });
});

describe("actual saved position interpretation", () => {
  it("accepts a closed SHORT with a zero 100% target and an open LONG only through its saved observation horizon", () => {
    const closed = chartSetupContextFixture();
    closed.outcome = { status: "available", value: { status: "tp", entryTimeUnix: 1000, entryPrice: 100, gateThreshold: null, tpPrice: 0, slPrice: 104, closeTimeUnix: 1000, closePrice: 0, riskReturn: 25, evaluatedAtUnix: 1100, observedThroughUnix: 1060, isFinal: true } };
    expect(parseChartSavedPosition(closed.recommendation, closed.outcome)).toMatchObject({ status: "available", value: { direction: "short", status: "tp", entryAt: 1000, endAt: 1000, tpPrice: 0 } });
    const open = chartSetupContextFixture(); open.recommendation = { status: "available", value: { direction: "long" } };
    open.outcome = { status: "available", value: { status: "unclosed", entryTimeUnix: 1000, entryPrice: 100, gateThreshold: null, tpPrice: 114, slPrice: 96, closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 1300, observedThroughUnix: 1240, isFinal: false } };
    expect(parseChartSavedPosition(open.recommendation, open.outcome)).toMatchObject({ status: "available", value: { direction: "long", status: "unclosed", endAt: 1240, closePrice: null } });
  });
  it.each([
    ["gate rejection", { status: "gate_failed", entryTimeUnix: 1000, entryPrice: 100, gateThreshold: 98, tpPrice: null, slPrice: null, closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 1100, observedThroughUnix: 1060, isFinal: true }],
    ["missing data", { status: "no_data", entryTimeUnix: null, entryPrice: null, gateThreshold: null, tpPrice: null, slPrice: null, closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 1100, observedThroughUnix: 1060, isFinal: false }],
    ["wrong direction levels", { status: "tp", entryTimeUnix: 1000, entryPrice: 100, gateThreshold: null, tpPrice: 114, slPrice: 96, closeTimeUnix: 1060, closePrice: 114, riskReturn: 2, evaluatedAtUnix: 1200, observedThroughUnix: 1120, isFinal: true }],
    ["invented open close", { status: "unclosed", entryTimeUnix: 1000, entryPrice: 100, gateThreshold: null, tpPrice: 86, slPrice: 104, closeTimeUnix: 1060, closePrice: null, riskReturn: null, evaluatedAtUnix: 1200, observedThroughUnix: 1120, isFinal: false }],
  ])("suppresses %s without invalidating the saved context", (_name, value) => {
    const saved = chartSetupContextFixture(); const parsed = parseChartSavedPosition(saved.recommendation, { status: "available", value });
    expect(parsed.status).toBe("unavailable"); expect(() => parseChartSetupContext({ ...saved, outcome: { status: "available", value } }, saved.setupId)).not.toThrow();
  });
  it("rejects a recommendation timestamp that does not identify the saved actual entry", () => {
    const saved = chartSetupContextFixture(); if (saved.recommendation.status !== "available" || typeof saved.recommendation.value !== "object" || saved.recommendation.value === null || Array.isArray(saved.recommendation.value)) throw new Error("fixture");
    saved.recommendation = { status: "available", value: { ...saved.recommendation.value, recommendedEntryAt: 1 } };
    const result = parseChartSavedPosition(saved.recommendation, saved.outcome); expect(result.status).toBe("unavailable");
    if (result.status !== "unavailable") throw new Error("expected unavailable position"); expect(result.reason).toContain("разному времени");
  });
});
