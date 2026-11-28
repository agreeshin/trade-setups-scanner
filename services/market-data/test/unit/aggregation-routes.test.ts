import Fastify from "fastify";
import swagger from "@fastify/swagger";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Kysely } from "kysely";
import type { MarketDataDB } from "../../src/db/schema.js";
import { createApiKeyGuard } from "../../src/auth.js";
import { TIMEFRAMES } from "../../src/aggregation/model.js";
import * as storage from "../../src/aggregation/storage.js";
import { registerAggregationRoutes } from "../../src/routes/aggregation.js";

vi.mock("../../src/aggregation/storage.js", async (original) => ({
  ...await original<typeof import("../../src/aggregation/storage.js")>(),
  createAggregationJob: vi.fn(), getAggregationJob: vi.fn(), cancelAggregationJob: vi.fn(), listAggregationJobs: vi.fn(),
  listAggregationTargets: vi.fn(), setAggregationTargets: vi.fn(), readAggregateCandles: vi.fn(), getAggregationStatus: vi.fn(),
}));
const headers = { "x-api-key": "test-key" };
const job: Awaited<ReturnType<typeof storage.getAggregationJob>> = { id: "514b7de4-6748-4119-9a4d-812c13d299ea", instrumentId: 1, kind: "history", timeframes: [...TIMEFRAMES],
  fromUnix: 1767225600, toUnix: 1767312000, effectiveFromUnix: 1767225600, effectiveToUnix: 1769904000, cursorUnix: 1767225600,
  status: "queued", error: null, sourceEpoch: "epoch", sourceGeneration: null, createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z" };
const page = { candles: [], heads: [], snapshot: { epoch: "epoch", revision: "12" }, nextCursorUnix: null, checkedAt: "2026-01-01T00:00:00Z" };
const app = () => {
  const value = Fastify({ ajv: { customOptions: { removeAdditional: false } } });
  const db = { selectFrom: () => ({ select: () => ({ where: () => ({ executeTakeFirst: () => Promise.resolve({ id: 1 }) }) }) }) } as unknown as Kysely<MarketDataDB>;
  registerAggregationRoutes(value, { db, requireApiKey: createApiKeyGuard(["test-key"]) }); return value;
};
const apps: ReturnType<typeof app>[] = [];
function server() { const value = app(); apps.push(value); return value; }
beforeEach(() => {
  vi.resetAllMocks(); vi.mocked(storage.createAggregationJob).mockResolvedValue(job);
  vi.mocked(storage.getAggregationJob).mockResolvedValue(job); vi.mocked(storage.cancelAggregationJob).mockResolvedValue({ ...job, status: "cancelled" });
  vi.mocked(storage.listAggregationJobs).mockResolvedValue([job]); vi.mocked(storage.listAggregationTargets).mockResolvedValue([]);
  vi.mocked(storage.setAggregationTargets).mockResolvedValue([]); vi.mocked(storage.readAggregateCandles).mockResolvedValue(page);
  vi.mocked(storage.getAggregationStatus).mockResolvedValue({ pendingJobs: 0, dirtyInstruments: 0, dirtyBytes: 0, oldestDirtyAt: null, targets: [] });
});
afterEach(async () => { await Promise.all(apps.splice(0).map((value) => value.close())); });

describe("saved aggregate API", () => {
  it("authenticates reads and writes before any storage operation", async () => {
    const value = server();
    for (const [method, url, payload] of [["GET", "/v1/aggregates/jobs", undefined], ["POST", "/v1/aggregates/jobs", {}], ["PUT", "/v1/aggregates/targets/1", { enabled: true }]] as const) {
      const response = await value.inject({ method, url, ...(payload ? { payload } : {}) }); expect(response.statusCode).toBe(401);
    }
    expect(storage.createAggregationJob).not.toHaveBeenCalled(); expect(storage.setAggregationTargets).not.toHaveBeenCalled();
  });
  it("defaults to closed real-complete saved history and never enqueues work on GET", async () => {
    const value = server();
    expect((await value.inject({ url: "/v1/aggregates/candles?instrumentId=1&timeframe=1M&fromUnix=1767225600&toUnix=1769904000", headers })).statusCode).toBe(200);
    expect(storage.readAggregateCandles).toHaveBeenCalledWith(expect.anything(), expect.objectContaining({ timeframe: "1M", includePartial: false, includeCurrent: false, limit: 200 }));
    await value.inject({ url: "/v1/aggregates/jobs", headers }); await value.inject({ url: "/v1/aggregates/status?instrumentId=1", headers });
    expect(storage.createAggregationJob).not.toHaveBeenCalled(); expect(storage.setAggregationTargets).not.toHaveBeenCalled();
  });
  it.each([
    "instrumentId=0&timeframe=1h&fromUnix=0&toUnix=60", "instrumentId=1&timeframe=1m&fromUnix=0&toUnix=60",
    "instrumentId=1&timeframe=1h&fromUnix=1&toUnix=60", "instrumentId=1&timeframe=1h&fromUnix=60&toUnix=0",
    "instrumentId=1&timeframe=1h&fromUnix=0&toUnix=60&limit=1001", "instrumentId=1&timeframe=1h&fromUnix=0&toUnix=60&afterUnix=0",
    "instrumentId=1&timeframe=1h&fromUnix=0&toUnix=60&snapshotEpoch=e",
  ])("rejects invalid bounds/timeframes/cursors: %s", async (query) => {
    expect((await server().inject({ url: `/v1/aggregates/candles?${query}`, headers })).statusCode).toBe(400);
    expect(storage.readAggregateCandles).not.toHaveBeenCalled();
  });
  it("binds pagination to snapshot and makes heads/partial opt-in", async () => {
    const response = await server().inject({ url: "/v1/aggregates/candles?instrumentId=1&timeframe=2m&fromUnix=0&toUnix=600&afterUnix=120&snapshotEpoch=e&snapshotRevision=3&includePartial=true&includeCurrent=true", headers });
    expect(response.statusCode).toBe(200);
    expect(storage.readAggregateCandles).toHaveBeenCalledWith(expect.anything(), expect.objectContaining({ snapshot: { epoch: "e", revision: "3" }, afterUnix: 120, includePartial: true, includeCurrent: true }));
  });
  it("admits saved empty-bucket quality through coverage only, with incomplete rows still explicit", async () => {
    const value = server();
    const query = "?instrumentId=1&timeframe=2m&fromUnix=0&toUnix=600";
    await value.inject({ url: `/v1/aggregates/candles${query}&includePartial=true`, headers });
    expect(storage.readAggregateCandles).toHaveBeenLastCalledWith(expect.anything(), expect.objectContaining({ includePartial: true, includeEmptyCoverage: false }));
    await value.inject({ url: `/v1/aggregates/coverage${query}`, headers });
    expect(storage.readAggregateCandles).toHaveBeenLastCalledWith(expect.anything(), expect.objectContaining({ includePartial: false, includeEmptyCoverage: true }));
    await value.inject({ url: `/v1/aggregates/coverage${query}&includePartial=true`, headers });
    expect(storage.readAggregateCandles).toHaveBeenLastCalledWith(expect.anything(), expect.objectContaining({ includePartial: true, includeEmptyCoverage: true }));
    expect((await value.inject({ url: `/v1/aggregates/candles${query}&includeEmptyCoverage=true`, headers })).statusCode).toBe(400);
  });
  it("starts only explicit idempotent history jobs and does not enable live", async () => {
    const value = server();
    const response = await value.inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload: { instrumentId: 1, fromUnix: job.fromUnix, toUnix: job.toUnix, idempotencyKey: "user-request-1" } });
    expect(response.statusCode).toBe(202); expect(response.json<{ job: typeof job }>().job.id).toBe(job.id);
    expect(storage.createAggregationJob).toHaveBeenCalledWith(expect.anything(), { instrumentId: 1, fromUnix: job.fromUnix, toUnix: job.toUnix, idempotencyKey: "user-request-1", timeframes: [...TIMEFRAMES] }, undefined);
    expect(storage.setAggregationTargets).not.toHaveBeenCalled();
    for (const extra of [{ timeframes: ["1h", "1h"] }, { idempotencyKey: "" }, { toUnix: 4_102_444_800 }]) {
      expect((await value.inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload: { instrumentId: 1, fromUnix: job.fromUnix, toUnix: job.toUnix, idempotencyKey: "request-2", ...extra } })).statusCode).toBe(400);
    }
    expect(storage.createAggregationJob).toHaveBeenCalledTimes(1);
  });
  it("saves only selected live choices, with no automatic historical fill", async () => {
    expect((await server().inject({ method: "PUT", url: "/v1/aggregates/targets/1", headers, payload: { enabled: false, timeframes: ["2m", "1M"] } })).statusCode).toBe(200);
    expect(storage.setAggregationTargets).toHaveBeenCalledWith(expect.anything(), [{ instrumentId: 1, timeframe: "2m", enabled: false }, { instrumentId: 1, timeframe: "1M", enabled: false }], undefined);
    expect(storage.createAggregationJob).not.toHaveBeenCalled();
  });
  it("preserves missing, conflicting and capacity outcomes instead of empty success", async () => {
    vi.mocked(storage.readAggregateCandles).mockRejectedValue(new storage.AggregationError("aggregate_snapshot_changed", "Restart pagination", 409));
    const response = await server().inject({ url: "/v1/aggregates/candles?instrumentId=1&timeframe=1h&fromUnix=0&toUnix=600", headers });
    expect(response.statusCode).toBe(409); expect(response.json<{ error: string }>().error).toBe("aggregate_snapshot_changed");
    vi.mocked(storage.createAggregationJob).mockRejectedValue(new storage.AggregationError("aggregation_capacity", "raw reserve protected", 429));
    const rejected = await server().inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload: { instrumentId: 1, fromUnix: job.fromUnix, toUnix: job.toUnix, idempotencyKey: "capacity" } });
    expect(rejected.statusCode).toBe(429); expect(rejected.json<{ error: string }>().error).toBe("aggregation_capacity");
  });
  it("offers bounded job detail/cancellation without touching live targets", async () => {
    const value = server();
    expect((await value.inject({ url: `/v1/aggregates/jobs/${job.id}`, headers })).statusCode).toBe(200);
    expect((await value.inject({ method: "POST", url: `/v1/aggregates/jobs/${job.id}/cancel`, headers })).json<{ job: typeof job }>().job.status).toBe("cancelled");
    expect((await value.inject({ url: "/v1/aggregates/jobs?limit=101", headers })).statusCode).toBe(400);
    expect(storage.cancelAggregationJob).toHaveBeenCalledWith(expect.anything(), job.id); expect(storage.setAggregationTargets).not.toHaveBeenCalled();
  });
  it("publishes input limits/default semantics in standalone OpenAPI", async () => {
    const value = Fastify(); apps.push(value); await value.register(swagger, { openapi: { info: { title: "test", version: "1" } } });
    registerAggregationRoutes(value, { db: {} as Kysely<MarketDataDB>, requireApiKey: createApiKeyGuard(["test-key"]) }); await value.ready();
    const schema = value.swagger(); expect(schema.paths?.["/v1/aggregates/jobs"]?.post?.responses?.["202"]).toBeDefined();
    expect(schema.paths?.["/v1/aggregates/candles"]?.get?.description).toContain("real-complete");
  });
});
