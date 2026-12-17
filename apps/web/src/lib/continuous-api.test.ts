import { afterEach, expect, it, vi } from "vitest";
import { getContinuousStudy, listContinuousStudies, pauseContinuousStudy, saveContinuousStudy, startContinuousStudy, stopContinuousStudy, type ContinuousConfig, type ContinuousProcess } from "./continuous-api";
import { cancelOptimizationStudy, deleteOptimizationStudy, getOptimizationStudy, listOptimizationStudies, summarizeOptimizationStudy, type OptimizationStudy } from "./optimization-api";

const config: ContinuousConfig = { lookbackDays: 30, minSetupsPerDay: [0, 0.6, 4], minMeanExpectancy: 0.15, adaptiveEnabled: false, study: {
  algorithmId: "future", algorithmVersion: "1", algorithmParams: { threshold: "1.25" }, algorithmSearch: {},
  analyticsParams: { clusterEnabled: true, clusterGapMinutes: 480, timeShiftMinutes: 3, priceChangePct: null }, analyticsSearch: {},
  instruments: [{ exchange: "bybit", category: "linear", symbol: "OLDUSDT" }], direction: "short", horizonMinutes: 10080,
  tpLevels: [4, 6], slLevels: [2, 4], minClosedPerCell: 1, seed: 42, maxTrials: 256, maxSeconds: 3600,
} };
const process: ContinuousProcess = { algorithmId: "future", status: "stopped", configRevision: 1, config, activeStudyId: null, phase: null, error: null, slots: [] };
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("uses authenticated real endpoints and preserves the date-free configuration", async () => {
  const fetch = vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify(path.includes("?") ? { processes: [process] } : process))));
  vi.stubGlobal("fetch", fetch);
  const signal = new AbortController().signal;
  expect((await listContinuousStudies("future", signal)).processes).toEqual([process]);
  await getContinuousStudy("future", signal);
  await saveContinuousStudy("future", config, signal);
  await startContinuousStudy("future", signal);
  await stopContinuousStudy("future", signal);
  expect(fetch.mock.calls.map(([path]) => path)).toEqual(["/v1/continuous-studies?algorithmId=future", "/v1/continuous-studies/future", "/v1/continuous-studies/future", "/v1/continuous-studies/future/start", "/v1/continuous-studies/future/stop"]);
  const [, init] = vi.mocked(globalThis.fetch).mock.calls[2]!;
  expect(init).toMatchObject({ method: "PUT", signal, credentials: "same-origin" });
  expect(new Headers(init?.headers).get("x-platform-request")).toBe("1");
  const body = init?.body;
  if (typeof body !== "string") throw new Error("Expected JSON request body");
  expect(JSON.parse(body)).toEqual(config);
  expect(config.study).not.toHaveProperty("setupMaturity");
});
it("pauses through the authenticated algorithm endpoint and uses Start to resume without a new payload", async () => {
  const pausing = { ...process, status: "running", desiredRunning: true, activeStudyId: 17, pauseRequested: true, pauseState: "pausing" };
  const running = { ...pausing, pauseRequested: false, pauseState: null };
  const fetch = vi.fn((_path: string, init?: RequestInit) => Promise.resolve(new Response(JSON.stringify(init?.method === "POST" && _path.endsWith("/pause") ? pausing : running), { status: 202 })));
  vi.stubGlobal("fetch", fetch);
  const signal = new AbortController().signal;
  expect(await pauseContinuousStudy("future", signal)).toEqual(pausing);
  expect(await startContinuousStudy("future", signal)).toEqual(running);
  expect(fetch.mock.calls.map(([path]) => path)).toEqual(["/v1/continuous-studies/future/pause", "/v1/continuous-studies/future/start"]);
  for (const [, init] of fetch.mock.calls) {
    expect(init).toMatchObject({ method: "POST", signal, credentials: "same-origin" });
    expect(new Headers(init?.headers).get("x-platform-request")).toBe("1");
    expect(init?.body).toBeUndefined();
  }
});
it.each([
  { pauseRequested: false, pauseState: null },
  { pauseRequested: true, pauseState: "pausing" },
  { pauseRequested: true, pauseState: "paused" },
])("accepts additive pause state without replacing the independent process status: %j", async (pause) => {
  const configured = { ...process, status: "error", error: { code: "source_unavailable", message: "Retry pending" }, ...pause };
  vi.stubGlobal("fetch", vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify(path.includes("?") ? { processes: [configured] } : configured)))));
  const signal = new AbortController().signal;
  expect(await getContinuousStudy("future", signal)).toEqual(configured);
  expect((await listContinuousStudies("future", signal)).processes).toEqual([configured]);
});
it.each([
  { pauseRequested: "true", pauseState: "pausing" },
  { pauseRequested: null, pauseState: null },
  { pauseRequested: true, pauseState: "stopped" },
  { pauseRequested: false, pauseState: "pausing" },
  { pauseRequested: true, pauseState: null },
  { pauseRequested: true },
  { pauseState: "paused" },
])("rejects malformed or mismatching additive pause fields: %j", async (pause) => {
  const invalid = { ...process, ...pause };
  vi.stubGlobal("fetch", vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify(path.includes("?") ? { processes: [invalid] } : invalid)))));
  const signal = new AbortController().signal;
  await expect(pauseContinuousStudy("future", signal)).rejects.toThrow("неподдерживаемый статус");
  await expect(listContinuousStudies("future", signal)).rejects.toThrow("не поддерживает контракт");
});
it("rejects a cross-algorithm pause ACK", async () => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, algorithmId: "other", pauseRequested: true, pauseState: "paused" })))));
  await expect(pauseContinuousStudy("future", new AbortController().signal)).rejects.toThrow("неподдерживаемый статус");
});
it.each([404, 501])("reports endpoint unavailable (%s), not a successful stopped process", async (status) => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response("{}", { status }))));
  await expect(listContinuousStudies("future", new AbortController().signal)).rejects.toThrow("пока недоступны");
});
it("rejects malformed successful responses and cross-algorithm mutation responses", async () => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response("{}"))));
  await expect(listContinuousStudies("future", new AbortController().signal)).rejects.toThrow("не поддерживает контракт");
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, algorithmId: "other" })))));
  await expect(startContinuousStudy("future", new AbortController().signal)).rejects.toThrow("неподдерживаемый статус");
});
it("accepts canonical configured and unconfigured endpoint responses", async () => {
  const configured = { ...process, ownerId: "admin", config: { ...config, lookbackDays: 0.5 }, slots: [
    { id: 5, minSetupsPerDay: 4, status: "active", activeGenerationId: 7, studyId: 17, meanExpectancy: 0.21,
      selectedCell: { tpPct: 14, slPct: 4, rawR: 0.32, meanR: 0.21, robustScore: 0.01 }, updatedAt: "2026-11-12T12:00:00Z" },
  ] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(configured)))));
  expect(await getContinuousStudy("future", new AbortController().signal)).toEqual(configured);
  const unconfigured = { algorithmId: "future", status: "stopped", configRevision: 0, config: null, activeStudyId: null, phase: null, error: null, slots: [] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(unconfigured)))));
  expect(await getContinuousStudy("future", new AbortController().signal)).toEqual(unconfigured);
});
const closedBoundary = Date.parse("2026-11-12T12:00:00Z") / 1000;
const incumbentSlot = { id: 5, minSetupsPerDay: 4, status: "warming", activeGenerationId: 7, studyId: 42, meanExpectancy: 0.21,
  selectedCell: { tpPct: 14, slPct: 4, rawR: 0.32, meanR: 0.21, robustScore: 0.01 }, updatedAt: "2026-11-12T12:00:00Z" };
const readinessSummary = { generationId: 7, totalInstruments: 822, readyInstruments: 815, waitingInstruments: 7,
  waitingReasons: [{ reason: "insufficient_history", count: 5 }, { reason: "waiting_tail", count: 2 }], otherWaitingInstruments: 0 };
it.each(["mean", "forecast", null, undefined])("preserves saved slot mode %s independently of the configured study mode", async (trendMode) => {
  const configured = { ...process, config: { ...config, study: { ...config.study, trendMode: "forecast" } },
    slots: [{ ...incumbentSlot, ...(trendMode === undefined ? {} : { trendMode }) }] };
  vi.stubGlobal("fetch", vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify(path.includes("?") ? { processes: [configured] } : configured)))));
  const signal = new AbortController().signal;
  expect(await getContinuousStudy("future", signal)).toEqual(configured);
  expect((await listContinuousStudies("future", signal)).processes).toEqual([configured]);
});
it.each(["active", "inactive", "error"])("accepts explicit live status %s for status-only badge rendering", async (activeStatus) => {
  const configured = { ...process, slots: [{ ...incumbentSlot, activeStatus }] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(configured)))));
  expect(await getContinuousStudy("future", new AbortController().signal)).toEqual(configured);
});
it.each(["other", false, 1])("rejects an invalid saved matrix mode %j", async (trendMode) => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [{ ...incumbentSlot, trendMode }] })))));
  await expect(getContinuousStudy("future", new AbortController().signal)).rejects.toThrow("неподдерживаемый статус");
});
it("preserves separate running, finalized, pending and incumbent study provenance", async () => {
  const slot = { ...incumbentSlot, runningStudyId: 43, finalizedGenerationId: 8, pendingGenerationId: 8, pendingStudyId: 42, activeStudyId: 41 };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [slot] })))));
  expect((await getContinuousStudy("future", new AbortController().signal)).slots[0]).toEqual(slot);
});
it.each([readinessSummary, null])("accepts the optional active-generation readiness summary without changing its scope: %j", async (liveReadinessSummary) => {
  const configured = { ...process, slots: [{ ...incumbentSlot, liveReadinessSummary }] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(configured)))));
  expect(await getContinuousStudy("future", new AbortController().signal)).toEqual(configured);
});
it("preserves generation mismatches for unknown-readiness rendering rather than assigning candidate counts to the incumbent", async () => {
  const liveReadinessSummary = { ...readinessSummary, generationId: 8 };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [{ ...incumbentSlot, liveReadinessSummary }] })))));
  expect((await getContinuousStudy("future", new AbortController().signal)).slots[0]).toMatchObject({ activeGenerationId: 7, liveReadinessSummary });
});
it.each([
  true, { ...readinessSummary, generationId: 0 }, { ...readinessSummary, generationId: "7" },
  { ...readinessSummary, totalInstruments: -1 }, { ...readinessSummary, totalInstruments: 822.5 },
  { ...readinessSummary, readyInstruments: Number.MAX_SAFE_INTEGER + 1 }, { ...readinessSummary, readyInstruments: "815" },
  { ...readinessSummary, waitingInstruments: 6 }, { ...readinessSummary, otherWaitingInstruments: -1 },
  { ...readinessSummary, otherWaitingInstruments: 1 }, { ...readinessSummary, waitingReasons: null },
  { ...readinessSummary, waitingReasons: [null] }, { ...readinessSummary, waitingReasons: [{ reason: 7, count: 7 }] },
  { ...readinessSummary, waitingReasons: [{ reason: "unknown", count: "7" }] },
  { ...readinessSummary, waitingReasons: [{ reason: "unknown", count: -1 }] },
  { ...readinessSummary, waitingReasons: [{ reason: "unknown", count: 8 }] },
  { ...readinessSummary, readyInstruments: 813, waitingInstruments: 9, waitingReasons: Array.from({ length: 9 }, (_, index) => ({ reason: `reason-${index}`, count: 1 })) },
])("rejects malformed or inconsistent readiness summaries: %j", async (liveReadinessSummary) => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [{ ...incumbentSlot, liveReadinessSummary }] })))));
  await expect(getContinuousStudy("future", new AbortController().signal)).rejects.toThrow("неподдерживаемый статус");
});
it.each(["warming", "ready", "error", "waiting_resource"])("preserves incumbent, pending %s and exact closed-boundary timestamps", async (pendingStatus) => {
  const configured = { ...process, slots: [{ ...incumbentSlot, activeStatus: "active", pendingGenerationId: 8, pendingStatus,
    readinessFrontier: closedBoundary, pendingError: pendingStatus === "error" ? { code: "history_missing", message: "Missing history" } : null, liveWatermark: 0 }] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(configured)))));
  const response = await getContinuousStudy("future", new AbortController().signal);
  expect(response).toEqual(configured);
  expect(response.slots[0]).toMatchObject({ activeGenerationId: 7, pendingGenerationId: 8, studyId: 42, readinessFrontier: closedBoundary, liveWatermark: 0 });
});
it("accepts explicit inactive/null fields and leaves legacy readiness absent rather than manufacturing ready", async () => {
  const inactive = { ...incumbentSlot, activeGenerationId: null, activeStatus: "inactive", pendingGenerationId: null, pendingStatus: null, readinessFrontier: null, pendingError: null, liveWatermark: null };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [inactive] })))));
  expect((await getContinuousStudy("future", new AbortController().signal)).slots).toEqual([inactive]);
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [incumbentSlot] })))));
  const legacy = (await getContinuousStudy("future", new AbortController().signal)).slots[0];
  expect(legacy).not.toHaveProperty("pendingStatus"); expect(legacy).not.toHaveProperty("activeStatus"); expect(legacy).not.toHaveProperty("liveReadinessSummary");
});
it.each([
  { activeStatus: "warming" }, { activeStatus: null }, { pendingGenerationId: 0 }, { pendingGenerationId: -1 }, { pendingGenerationId: "8" }, { pendingGenerationId: 1.5 },
  { runningStudyId: 0 }, { finalizedGenerationId: "8" }, { activeStudyId: -1 }, { pendingStudyId: 1.5 },
  { pendingStatus: 7 }, { readinessFrontier: -60 }, { readinessFrontier: closedBoundary + 1 }, { readinessFrontier: "1794484800" },
  { liveWatermark: -60 }, { liveWatermark: closedBoundary + 0.5 }, { liveWatermark: Number.MAX_SAFE_INTEGER + 1 }, { liveWatermark: "0" },
])("rejects malformed rollout fields %j", async (patch) => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ ...process, slots: [{ ...incumbentSlot, ...patch }] })))));
  await expect(getContinuousStudy("future", new AbortController().signal)).rejects.toThrow("неподдерживаемый статус");
});
it.each(["history unavailable", 0, false, ["history", { detail: "opaque" }]])("preserves opaque JSON pendingError %j without requiring an invented error shape", async (pendingError) => {
  const configured = { ...process, slots: [{ ...incumbentSlot, pendingError }] };
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(configured)))));
  expect((await getContinuousStudy("future", new AbortController().signal)).slots[0]).toMatchObject({ pendingError });
});

it("preserves both canonical continuous links in detail and compact history without retaining result/events", async () => {
  const detail: OptimizationStudy = { id: 17, origin: "continuous", continuousGenerationId: 7, continuousSlotId: 5, status: "running",
    spec: { ...config.study, fromUnix: 1793491200, toUnix: 1794096000, setupMaturity: 0, minSetupsPerDay: 4 },
    progress: { phase: "acquiring", evaluatedCandidates: 0, scorableCandidates: 0, maxTrials: 256, elapsedSeconds: 1, bestScore: null },
    result: null, error: null, createdAt: "2026-11-12T12:00:00Z", updatedAt: "2026-11-12T12:00:00Z", events: [] };
  const summary = summarizeOptimizationStudy(detail);
  expect(summary).toMatchObject({ origin: "continuous", continuousGenerationId: 7, continuousSlotId: 5 });
  expect(summary).not.toHaveProperty("result"); expect(summary).not.toHaveProperty("events");
  vi.stubGlobal("fetch", vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify(path.includes("?") ? { studies: [summary], total: 1, limit: 1, offset: 0 } : detail)))));
  expect((await getOptimizationStudy(17, new AbortController().signal)).continuousSlotId).toBe(5);
  expect((await listOptimizationStudies("future", new AbortController().signal)).studies[0]).toMatchObject({ origin: "continuous", continuousGenerationId: 7, continuousSlotId: 5 });
});
it("explains canonical referenced-history and owner-stop conflicts without mislabelling them as active/manual jobs", async () => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ error: "continuous_history_referenced" }), { status: 409 }))));
  await expect(deleteOptimizationStudy(17, new AbortController().signal)).rejects.toThrow("связано с адаптивным профилем");
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ error: "continuous_owner_stop_required" }), { status: 409 }))));
  await expect(cancelOptimizationStudy(17, new AbortController().signal)).rejects.toThrow("общую остановку");
});
