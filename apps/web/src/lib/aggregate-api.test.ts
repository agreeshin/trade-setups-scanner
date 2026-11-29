import { afterEach, expect, it, vi } from "vitest";
import { AGGREGATE_TIMEFRAMES, aggregateLivePath, aggregateReadPath, cancelAggregateHistory, createAggregateHistory, parseAggregateLiveOverview, saveAggregateLive } from "./aggregate-api";

afterEach(() => vi.unstubAllGlobals());
it("uses a bounded live read cursor and rejects unsupported producers instead of assuming fresh or empty success", () => {
  expect(aggregateLivePath()).toBe("/v1/history/aggregates/live?limit=100");
  expect(aggregateLivePath({ afterInstrumentId: 100, instrumentId: 101 })).toBe("/v1/history/aggregates/live?limit=100&afterInstrumentId=100&instrumentId=101");
  const empty = { version: 1, control: "collection_targets", checkedAt: "2026-01-01T00:00:00Z", timeframes: [...AGGREGATE_TIMEFRAMES], items: [], nextAfterInstrumentId: null };
  expect(parseAggregateLiveOverview(empty)).toEqual(empty);
  expect(() => parseAggregateLiveOverview({})).toThrow(/Неподдерживаемый формат/);
  expect(() => parseAggregateLiveOverview({ ...empty, version: 2 })).toThrow(/неизвестна/);
  expect(() => parseAggregateLiveOverview({ ...empty, timeframes: ["1h"] })).toThrow(/неизвестна/);
});
it("uses bounded saved-only reads with explicit flags and snapshot-bound cursor", () => {
  const input = { instrumentId: 2, timeframe: "1M" as const, fromUnix: 0, toUnix: 600, includePartial: false, includeCurrent: false };
  const path = aggregateReadPath(input); const query = new URL(path, "http://fixture").searchParams;
  expect(aggregateReadPath(input, "coverage")).toContain("/v1/history/aggregates/coverage?");
  expect(query.get("timeframe")).toBe("1M"); expect(query.get("limit")).toBe("50"); expect(query.get("includeCurrent")).toBe("false");
  expect(() => aggregateReadPath({ ...input, afterUnix: 120 })).toThrow("снимок");
  const next = new URL(aggregateReadPath({ ...input, afterUnix: 120, snapshot: { epoch: "e", revision: "123" } }), "http://fixture").searchParams;
  expect(next.get("snapshotEpoch")).toBe("e"); expect(next.get("snapshotRevision")).toBe("123"); expect(next.get("afterUnix")).toBe("120");
});
it("forwards explicit mutations with browser authentication/CSRF header and stable idempotency", async () => {
  const fetch = vi.fn<(path: string, init?: RequestInit) => Promise<Response>>(() => Promise.resolve(new Response(JSON.stringify({ job: { id: "job" }, targets: [] })))); vi.stubGlobal("fetch", fetch);
  const input = { instrumentId: 3, timeframes: ["2m", "1M"] as const, fromUnix: 0, toUnix: 600, idempotencyKey: "same-request" };
  await createAggregateHistory(input); await saveAggregateLive(3, ["1M"], false); await cancelAggregateHistory("job");
  expect(fetch.mock.calls.map(([path]) => path)).toEqual(["/v1/history/aggregates/jobs", "/v1/history/aggregates/targets/3", "/v1/history/aggregates/jobs/job/cancel"]);
  const first = fetch.mock.calls[0] as unknown as [string, RequestInit];
  expect(typeof first[1].body).toBe("string");
  expect(JSON.parse(first[1].body as string)).toEqual(input); expect(first[1].credentials).toBe("same-origin"); expect(new Headers(first[1].headers).get("x-platform-request")).toBe("1");
});
it("surfaces admission/conflict failures without mutation retries or default success", async () => {
  const fetch = vi.fn(() => Promise.resolve(new Response(JSON.stringify({ error: "aggregation_capacity", message: "Raw reserve protected" }), { status: 429 }))); vi.stubGlobal("fetch", fetch);
  await expect(createAggregateHistory({ instrumentId: 1, timeframes: ["2m"], fromUnix: 0, toUnix: 600, idempotencyKey: "retry-key" })).rejects.toThrow("Raw reserve protected");
  expect(fetch).toHaveBeenCalledTimes(1);
});
