import { afterEach, expect, it, vi } from "vitest";
import producerPagesJson from "../../test/study-actual-producer-pages.json?raw";
import { canDeleteStudy, canPauseStudy, canPlayStudy, createOptimizationStudy, deleteOptimizationStudy, getOptimizationStudy, isActiveStudy, isResistanceContinuousResult, listOptimizationStudies, optimizationProgress, pauseOptimizationStudy, playOptimizationStudy, summarizeOptimizationStudy, type OptimizationStudy } from "./optimization-api";
import { resistanceContinuousStudy } from "../../test/resistance-continuous-result-fixture";
import { resistanceManualStudy } from "../../test/resistance-manual-result-fixture";

type ProducerPhase = "idle" | "queued" | "running" | "completed" | "failed";
// Sanitized real cookie-authenticated HTTP list responses, captured on 2026-11-20.
// Preserve the wire bodies: never preparse them through the frontend fixture builders.
const producerPages = JSON.parse(producerPagesJson) as Record<ProducerPhase, {
  studies: { id: number; actual: Record<string, unknown> }[]; total: number; limit: number; offset: number;
}>;

afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("keeps native Manual terminal metadata, nullable recipe and measured counts without synthesizing a Continuous result", async () => {
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(resistanceManualStudy)));
  vi.stubGlobal("fetch", fetch);
  const saved = await getOptimizationStudy(62, new AbortController().signal);
  const original = JSON.stringify(saved);
  expect(isResistanceContinuousResult(saved.result)).toBe(false);
  expect(saved.result).toEqual(resistanceManualStudy.result);
  expect(optimizationProgress(saved)).toEqual(resistanceManualStudy.progress);
  const summary = summarizeOptimizationStudy(saved);
  expect(summary.bestScore).toBe(0.5);
  expect(summary.forecastBest).toBeNull();
  expect(summary.progress).toEqual(resistanceManualStudy.progress);
  expect(summary).not.toHaveProperty("result");
  expect(summary).not.toHaveProperty("events");
  expect(summary.recommendedPair).toEqual(saved.recommendedPair ?? null);
  expect(JSON.stringify(saved)).toBe(original);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("keeps native scientific DTO fields unchanged while projecting only committed display counters", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(resistanceContinuousStudy))));
  const saved = await getOptimizationStudy(61, new AbortController().signal);
  const original = JSON.stringify(saved);
  expect(isResistanceContinuousResult(saved.result)).toBe(true);
  expect(saved.result).toEqual(resistanceContinuousStudy.result);
  expect(optimizationProgress(saved)).toEqual({ phase: "native_search", evaluatedCandidates: 8, scorableCandidates: 3,
    maxTrials: 256, elapsedSeconds: 12.5, bestScore: 0.28 });
  const summary = summarizeOptimizationStudy(saved);
  expect(summary.bestScore).toBe(0.28);
  expect(summary.progress).toEqual(resistanceContinuousStudy.progress);
  expect(summary.forecastBest).toBeNull();
  expect(summary).not.toHaveProperty("result");
  expect(summary).not.toHaveProperty("events");
  expect(summary.recommendedPair).toEqual(saved.recommendedPair ?? null);
  expect(saved.result?.best).not.toHaveProperty("provenance");
  expect(saved.result?.best).not.toHaveProperty("conclusions");
  expect(JSON.stringify(saved)).toBe(original);
});

it.each([null, 0, -0.125])("unwraps versioned native progress for display without changing saved bytes or score (%s)", async (bestScore) => {
  // Source-shaped resistance_runtime.rs publication, not a captured HTTP run.
  const progress = { format: "resistance-continuous-v1", maxTrials: 256,
    native: { ...resistanceContinuousStudy.progress, best_score: bestScore, scorable_trials: bestScore === null ? 0 : 3 } };
  const wire = { ...resistanceContinuousStudy, status: "running", result: null, progress };
  const before = JSON.stringify(wire);
  const fetch = vi.fn().mockResolvedValue(new Response(before));
  vi.stubGlobal("fetch", fetch);
  const saved = await getOptimizationStudy(61, new AbortController().signal);
  expect(optimizationProgress(saved)).toEqual({ phase: "native_search", evaluatedCandidates: 8, scorableCandidates: bestScore === null ? 0 : 3,
    maxTrials: 256, elapsedSeconds: 12.5, bestScore });
  const summary = summarizeOptimizationStudy(saved);
  expect(summary.bestScore).toBe(bestScore);
  expect(summary.progress).toBe(saved.progress);
  expect(summary).not.toHaveProperty("result");
  expect(JSON.stringify(saved)).toBe(before);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it.each([null, 0])("preserves legacy and native Manual common progress unchanged (%s)", (bestScore) => {
  const progress = { ...resistanceManualStudy.progress, bestScore };
  for (const algorithmId of ["price_volume_spike", "resistance_short"]) {
    const saved = { ...resistanceManualStudy, spec: { ...resistanceManualStudy.spec, algorithmId }, progress };
    const before = JSON.stringify(saved);
    expect(optimizationProgress(saved)).toBe(progress);
    expect(JSON.stringify(saved)).toBe(before);
  }
});

it.each([
  ["unsupported version", { format: "resistance-continuous-v2" }],
  ["missing version", { format: undefined }],
  ["missing native", { native: undefined }],
  ["null native", { native: null }],
  ["array native", { native: [] }],
  ["missing elapsed", { native: { ...resistanceContinuousStudy.progress, elapsed_ms: undefined } }],
  ["negative elapsed", { native: { ...resistanceContinuousStudy.progress, elapsed_ms: -1 } }],
  ["unsafe counter", { native: { ...resistanceContinuousStudy.progress, committed_core_steps: Number.MAX_SAFE_INTEGER + 1 } }],
  ["missing score", { native: { ...resistanceContinuousStudy.progress, best_score: undefined } }],
  ["string score", { native: { ...resistanceContinuousStudy.progress, best_score: "0" } }],
  ["invalid trial budget", { maxTrials: 0 }],
  ["scorable exceeds committed", { native: { ...resistanceContinuousStudy.progress, scorable_trials: 9 } }],
] as const)("rejects a malformed native envelope at detail/list boundaries and display: %s", async (_fault, patch) => {
  const progress = { format: "resistance-continuous-v1", native: resistanceContinuousStudy.progress, maxTrials: 256, ...patch };
  const wire = { ...resistanceContinuousStudy, progress };
  const saved = wire as unknown as OptimizationStudy;
  expect(() => optimizationProgress(saved)).toThrow("native-прогресс");
  const fetch = vi.fn().mockResolvedValueOnce(new Response(JSON.stringify(wire)))
    .mockResolvedValueOnce(new Response(JSON.stringify({ studies: [{ ...wire, bestScore: null }], limit: 20, offset: 0, total: 1 })));
  vi.stubGlobal("fetch", fetch);
  await expect(getOptimizationStudy(61, new AbortController().signal)).rejects.toMatchObject({ status: 502 });
  await expect(listOptimizationStudies(undefined, new AbortController().signal, 20)).rejects.toMatchObject({ status: 502 });
  expect(fetch).toHaveBeenCalledTimes(2);
});

it.each([NaN, Infinity, -Infinity])("rejects non-finite native scores rather than displaying zero (%s)", (best_score) => {
  const progress = { format: "resistance-continuous-v1" as const, native: { ...resistanceContinuousStudy.progress, best_score }, maxTrials: 256 };
  expect(() => optimizationProgress({ ...resistanceContinuousStudy, progress })).toThrow("native-прогресс");
});

it("reads native compact-list progress without fetching a detail or inventing the missing server bestScore", async () => {
  const row: Record<string, unknown> = { ...resistanceContinuousStudy, bestScore: null };
  delete row.result; delete row.events; delete row.recommendedPair;
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify({ studies: [row], limit: 20, offset: 0, total: 1 })));
  vi.stubGlobal("fetch", fetch);
  const page = await listOptimizationStudies(undefined, new AbortController().signal, 20);
  expect(page.studies[0]?.bestScore).toBeNull();
  expect(optimizationProgress(page.studies[0]!)).toMatchObject({ elapsedSeconds: 12.5, bestScore: 0.28 });
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(page.studies[0]).not.toHaveProperty("result");
});

it("preserves a native zero objective score rather than substituting interim progress or a forecast pair", () => {
  const saved = { ...resistanceContinuousStudy, result: { ...resistanceContinuousStudy.result,
    best: { ...resistanceContinuousStudy.result.best, objective_score: 0 } } };
  expect(summarizeOptimizationStudy(saved).bestScore).toBe(0);
  expect(summarizeOptimizationStudy(saved).forecastBest).toBeNull();
});

it("requests bounded paginated compact summaries and keeps top-level bestScore", async () => {
  const page = { studies: [{ id: 7, status: "completed", bestScore: 0.25, forecastBest: { forecastR: 0.8, meanR: -0.3, tpPct: 6, slPct: 4 } }], total: 42, limit: 10, offset: 20 };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(page)));
  vi.stubGlobal("fetch", fetch);
  const controller = new AbortController();
  expect(await listOptimizationStudies("price/drop", controller.signal, 10, 20)).toEqual(page);
  const [path, init] = fetch.mock.calls[0] as [string, RequestInit];
  const query = new URL(path, "http://localhost").searchParams;
  expect(Object.fromEntries(query)).toEqual({ limit: "10", offset: "20", algorithmId: "price/drop" });
  expect(init.signal).toBe(controller.signal);
  expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
});

it("deletes by ID with browser mutation guard and never sends settings writes", async () => {
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify({ deleted: true, id: 7 })));
  vi.stubGlobal("fetch", fetch);
  expect(await deleteOptimizationStudy(7, new AbortController().signal)).toEqual({ deleted: true, id: 7 });
  expect(fetch.mock.calls[0]?.[0]).toBe("/v1/optimization-studies/7");
  const init = fetch.mock.calls[0]?.[1] as RequestInit;
  expect(init.method).toBe("DELETE");
  expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
});

it("sends revision-bound Pause/Play and preserves control metadata in compact responses", async () => {
  const running = { id: 7, origin: "manual", status: "running", manualControl: { revision: 3, supportsPause: true }, spec: {}, progress: { bestScore: 0.2 }, error: null, result: null, events: [], createdAt: "now", updatedAt: "now" } as unknown as OptimizationStudy;
  const fetch = vi.fn((path: string) => Promise.resolve(new Response(JSON.stringify({ ...running, status: path.endsWith("/pause") ? "pausing" : "queued", manualControl: { revision: 4, supportsPause: true } }), { status: 202 })));
  vi.stubGlobal("fetch", fetch);
  const signal = new AbortController().signal;
  const pausing = await pauseOptimizationStudy(running, signal);
  expect(pausing.status).toBe("pausing");
  expect(summarizeOptimizationStudy(pausing).manualControl).toEqual({ revision: 4, supportsPause: true });
  const resumed = await playOptimizationStudy({ ...pausing, status: "paused" }, signal);
  expect(resumed.status).toBe("queued");
  expect(fetch.mock.calls.map(([path]) => path)).toEqual(["/v1/optimization-studies/7/pause", "/v1/optimization-studies/7/play"]);
  for (const [index, [, init]] of vi.mocked(globalThis.fetch).mock.calls.entries()) {
    expect(init).toMatchObject({ method: "POST", signal, credentials: "same-origin" });
    expect(new Headers(init?.headers).get("x-platform-request")).toBe("1");
    expect(JSON.parse(init?.body as string)).toEqual({ expectedControlRevision: index === 0 ? 3 : 4 });
  }
});

it.each([
  ["queued", true, false, false], ["running", false, true, false], ["pausing", false, false, false],
  ["paused", false, false, true], ["cancel_requested", false, false, false],
  ["completed", true, false, false], ["cancelled", true, false, false], ["failed", true, false, false],
] as const)("derives narrow manual actions for %s", (status, deletable, pausable, playable) => {
  const study = { id: 7, status, origin: "manual" as const, manualControl: { revision: 0, supportsPause: true } };
  expect(canDeleteStudy(study)).toBe(deletable);
  expect(canPauseStudy(study)).toBe(pausable);
  expect(canPlayStudy(study)).toBe(playable);
  expect(isActiveStudy(study)).toBe(!["completed", "cancelled", "failed"].includes(status));
  expect(canPauseStudy({ ...study, manualControl: null })).toBe(false);
  expect(canPlayStudy({ id: study.id, status, origin: study.origin })).toBe(false);
  expect(canPauseStudy({ ...study, origin: "continuous" })).toBe(false);
  expect(canPlayStudy({ ...study, origin: "continuous" })).toBe(false);
  if (status === "queued") expect(canDeleteStudy({ ...study, origin: "continuous" })).toBe(false);
});

it.each([{ revision: -1, supportsPause: true }, { revision: 1.5, supportsPause: true }, { revision: 1, supportsPause: "true" }])("rejects malformed additive manual control metadata: %j", async (manualControl) => {
  vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify({ id: 7, status: "paused", manualControl })))));
  await expect(getOptimizationStudy(7, new AbortController().signal)).rejects.toThrow("статус исследования");
});

it("keeps the normalized creation body unchanged and passes the optional idempotency header", async () => {
  const spec = { algorithmId: "future" } as OptimizationStudy["spec"];
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify({ id: 7, status: "queued", manualControl: { revision: 0, supportsPause: true } }), { status: 202 }));
  vi.stubGlobal("fetch", fetch);
  await createOptimizationStudy(spec, new AbortController().signal, "f".repeat(32));
  const [, init] = fetch.mock.calls[0] as [string, RequestInit];
  expect(new Headers(init.headers).get("Idempotency-Key")).toBe("f".repeat(32));
  expect(JSON.parse(init.body as string)).toEqual(spec);
});

it("preserves an interim bestScore without retaining full mutation-response details", () => {
  const study = { id: 7, status: "cancel_requested", spec: {}, progress: { bestScore: 0.125 }, result: null, events: ["large-event"], error: null, createdAt: "now", updatedAt: "now" } as unknown as OptimizationStudy;
  const summary = summarizeOptimizationStudy(study);
  expect(summary.bestScore).toBe(0.125);
  expect(summary.forecastBest).toBeNull();
  expect(summary).not.toHaveProperty("result");
  expect(summary).not.toHaveProperty("events");
  expect(summarizeOptimizationStudy({ ...study, result: { best: { score: 0 }, progress: study.progress, reason: "cancelled" } } as OptimizationStudy).bestScore).toBe(0);
});

it("preserves the server forecast pair in a compact mutation summary without inferring it from score", () => {
  const forecastBest = { forecastR: 0, meanR: -0.75, tpPct: 6, slPct: 4 };
  const study = { id: 7, status: "completed", spec: {}, progress: { bestScore: 9 }, result: { best: { score: 8, matrix: [{ forecastRiskExpectancy: 100 }] } },
    forecastBest, events: ["large-event"], error: null, createdAt: "now", updatedAt: "now" } as unknown as OptimizationStudy;
  const summary = summarizeOptimizationStudy(study);
  expect(summary).toMatchObject({ bestScore: 8, forecastBest });
  expect(summary).not.toHaveProperty("result");
  expect(summary).not.toHaveProperty("events");
  expect(summarizeOptimizationStudy({ ...study, forecastBest: null }).forecastBest).toBeNull();
});

it.each(["idle", "queued", "running", "completed", "failed"] as const)("parses the real %s HTTP list producer with one bounded GET and no actual discovery", async (phase) => {
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(producerPages[phase])));
  vi.stubGlobal("fetch", fetch);
  const controller = new AbortController();
  const page = await listOptimizationStudies("price_volume_spike", controller.signal, 100, 0);
  expect(page).toMatchObject({ total: 2, limit: 100, offset: 0 });
  expect(page.studies.map((study) => study.id)).toEqual([2, 1]);
  expect(page.studies.find((study) => study.id === 2)?.actual).toEqual({ studyId: 2, eligibility: { eligible: false, reason: "execution_start_unavailable" },
    jobId: null, revision: 0, status: "not_calculated", stage: null, observedThroughUnix: null, counts: null, meanR: null, error: null });
  const actual = page.studies.find((study) => study.id === 1)?.actual;
  expect(actual).toMatchObject({ studyId: 1, eligibility: { eligible: true, reason: null }, status: phase === "idle" ? "not_calculated" : phase,
    stage: phase === "idle" ? null : phase === "running" ? "evaluating" : phase,
    revision: phase === "idle" ? 0 : phase === "failed" ? 2 : 1, observedThroughUnix: phase === "idle" ? null : 1795189680 });
  if (phase === "completed") {
    expect(actual?.meanR).toBe(0);
    expect(actual?.counts).toEqual({ total: 2, closed: 2, tp: 1, sl: 1, gateFailed: 0, unclosed: 0, noData: 0 });
    expect(actual?.error).toBeNull();
  } else {
    expect(actual?.meanR).toBeNull(); expect(actual?.counts).toBeNull();
    expect(actual?.error).toEqual(phase === "failed" ? { code: "fixture-failure", stage: "compute", message: "fixture-failure" } : null);
  }
  expect(fetch).toHaveBeenCalledTimes(1);
  const [path, init] = fetch.mock.calls[0] as [string, RequestInit];
  expect(path).toBe("/v1/optimization-studies?limit=100&offset=0&algorithmId=price_volume_spike");
  expect(init.signal).toBe(controller.signal); expect(init.method ?? "GET").toBe("GET");
  expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
});

it.each(["missing eligibility", "active null stage", "invalid counts"] as const)("keeps strict producer validation for %s instead of inferring a fallback", async (fault) => {
  const phase = fault === "invalid counts" ? "completed" : "queued";
  const page = structuredClone(producerPages[phase]);
  const row = page.studies.find((study) => study.id === 1)!;
  if (fault === "missing eligibility") delete row.actual.eligibility;
  if (fault === "active null stage") row.actual.stage = null;
  if (fault === "invalid counts") row.actual.counts = { total: 1, closed: 2, tp: 1, sl: 1, gateFailed: 0, unclosed: 0, noData: 0 };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(page)));
  vi.stubGlobal("fetch", fetch);
  await expect(listOptimizationStudies("price_volume_spike", new AbortController().signal, 100, 0)).rejects.toThrow("Некорректный ответ расчёта матожидания");
  expect(fetch).toHaveBeenCalledTimes(1);
});
