import { apiFetch } from "./platform-api";

export const AGGREGATE_TIMEFRAMES = ["2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"] as const;
export type AggregateTimeframe = typeof AGGREGATE_TIMEFRAMES[number];
export interface AggregateTarget { instrumentId: number; timeframe: AggregateTimeframe; enabled: boolean; revision: string; updatedAt: string }
export interface AggregateJob {
  id: string; instrumentId: number; kind: string; timeframes: AggregateTimeframe[]; status: string;
  fromUnix: number; toUnix: number; effectiveFromUnix: number; effectiveToUnix: number; cursorUnix: number;
  error: string | null; createdAt: string; updatedAt: string;
}
export interface SavedAggregate {
  instrumentId: number; timeframe: AggregateTimeframe; openTimeUnix: number; endTimeUnix: number;
  candle: { open: string; high: string; low: string; close: string; volume: string; quoteTurnover: string } | null;
  timeClosed: boolean; realComplete: boolean; realMinutes: number; expectedMinutes: number;
  dataThroughUnix: number | null; maxMinuteUnix: number | null;
  quality: { incompleteReasons?: string[]; noTradeMinutes?: number; missingMinutes?: number; lifecyclePartial?: boolean };
  provenance: { version?: number; normalizationVersion?: number; source?: string; sourceEpoch?: string; sourceGeneration?: string; sourceThroughUnix?: number; jobId?: string };
  computedAt: string; materializationAgeSeconds: number; sourceLagSeconds: number | null;
  revision: string; current: boolean; liveEnabled: boolean; stale: boolean;
}
export interface AggregatePage {
  candles: SavedAggregate[]; heads: SavedAggregate[]; nextCursorUnix: number | null;
  snapshot: { epoch: string; revision: string }; checkedAt: string;
}
export interface AggregateReadSelection {
  instrumentId: number; timeframe: AggregateTimeframe; fromUnix: number; toUnix: number;
  includePartial: boolean; includeCurrent: boolean;
  afterUnix?: number; snapshot?: AggregatePage["snapshot"];
}
export type LiveReadiness = "disabled" | "pending" | "warming" | "catching_up" | "waiting_raw" | "throttled" | "fresh" | "failed";
export interface AggregateLiveOverview {
  catchupCapacity?: { configured: number; cpuCeiling: number; limit: number; busy: number; lastClaimMs: number | null; limitedBy: string | null };
  version: 1; control: "collection_targets"; checkedAt: string; timeframes: AggregateTimeframe[];
  items: {
    instrumentId: number; symbol: string; rawEnabled: boolean; rawLatestOpenTimeUnix: number | null; expectedRawOpenTimeUnix: number; rawWaiting: boolean;
    rawRegistrationLagMs?: number | null;
    job: null | { id: string; status: string; phase: null | "bootstrap" | "catchup" | "fresh"; cursorUnix: number; goalUnix: number | null; admitted: boolean; error: string | null; updatedAt: string };
    timeframes: {
      timeframe: AggregateTimeframe; enabled: boolean; state: LiveReadiness; floorUnix: number | null;
      head: null | { openTimeUnix: number; endTimeUnix: number; realMinutes: number; expectedMinutes: number; dataThroughUnix: number | null;
        maxMinuteUnix: number | null; sourceThroughUnix: number | null; computedAt: string; stale: boolean; registrationToHeadMs?: number | null };
    }[];
  }[];
  nextAfterInstrumentId: number | null;
}
export function aggregateLivePath(input: { afterInstrumentId?: number; instrumentId?: number } = {}): string {
  const params = new URLSearchParams({ limit: "100" });
  if (input.afterInstrumentId !== undefined) params.set("afterInstrumentId", String(input.afterInstrumentId));
  if (input.instrumentId !== undefined) params.set("instrumentId", String(input.instrumentId));
  return `/v1/history/aggregates/live?${params}`;
}
export function parseAggregateLiveOverview(value: unknown): AggregateLiveOverview {
  const record = (input: unknown): input is Record<string, unknown> => input !== null && typeof input === "object";
  const integer = (input: unknown): input is number => typeof input === "number" && Number.isSafeInteger(input);
  const nullableInteger = (input: unknown) => input === null || integer(input);
  const count = (input: unknown) => integer(input) && input >= 0;
  const nullableText = (input: unknown) => input === null || typeof input === "string";
  const date = (input: unknown) => typeof input === "string" && Number.isFinite(Date.parse(input));
  const frames = (input: unknown): input is AggregateTimeframe[] => Array.isArray(input) && input.length === AGGREGATE_TIMEFRAMES.length
    && new Set(input).size === AGGREGATE_TIMEFRAMES.length && input.every((tf: unknown) => typeof tf === "string" && (AGGREGATE_TIMEFRAMES as readonly string[]).includes(tf));
  const readiness = ["disabled", "pending", "warming", "catching_up", "waiting_raw", "throttled", "fresh", "failed"];
  const valid = record(value) && value.version === 1 && value.control === "collection_targets" && date(value.checkedAt)
    && (value.catchupCapacity === undefined || (record(value.catchupCapacity) && count(value.catchupCapacity.configured)
      && count(value.catchupCapacity.cpuCeiling) && count(value.catchupCapacity.limit) && count(value.catchupCapacity.busy)
      && (value.catchupCapacity.lastClaimMs === null || count(value.catchupCapacity.lastClaimMs)) && nullableText(value.catchupCapacity.limitedBy)))
    && frames(value.timeframes) && nullableInteger(value.nextAfterInstrumentId) && Array.isArray(value.items) && value.items.length <= 100
    && value.items.every((item: unknown) => record(item) && integer(item.instrumentId) && item.instrumentId > 0 && typeof item.symbol === "string"
      && typeof item.rawEnabled === "boolean" && typeof item.rawWaiting === "boolean" && nullableInteger(item.rawLatestOpenTimeUnix) && integer(item.expectedRawOpenTimeUnix)
      && (item.rawRegistrationLagMs == null || count(item.rawRegistrationLagMs))
      && (item.job === null || (record(item.job) && typeof item.job.id === "string" && typeof item.job.status === "string"
        && (item.job.phase === null || (typeof item.job.phase === "string" && ["bootstrap", "catchup", "fresh"].includes(item.job.phase))) && integer(item.job.cursorUnix)
        && nullableInteger(item.job.goalUnix) && typeof item.job.admitted === "boolean" && nullableText(item.job.error) && date(item.job.updatedAt)))
      && Array.isArray(item.timeframes) && frames(item.timeframes.map((tf: unknown) => record(tf) ? tf.timeframe : null))
      && item.timeframes.every((tf: unknown) => record(tf) && typeof tf.enabled === "boolean" && typeof tf.state === "string" && readiness.includes(tf.state) && nullableInteger(tf.floorUnix)
        && (tf.head === null || (record(tf.head) && integer(tf.head.openTimeUnix) && integer(tf.head.endTimeUnix)
          && (tf.head.registrationToHeadMs == null || count(tf.head.registrationToHeadMs))
          && integer(tf.head.realMinutes) && integer(tf.head.expectedMinutes) && nullableInteger(tf.head.dataThroughUnix)
          && nullableInteger(tf.head.maxMinuteUnix) && nullableInteger(tf.head.sourceThroughUnix) && date(tf.head.computedAt) && typeof tf.head.stale === "boolean"))));
  if (!valid) throw new Error("Неподдерживаемый формат обзора live: актуальность неизвестна.");
  return value as unknown as AggregateLiveOverview;
}
export function aggregateReadPath(input: AggregateReadSelection, resource: "candles" | "coverage" = "candles"): string {
  if (input.afterUnix !== undefined && !input.snapshot) throw new Error("Для следующей страницы нужен исходный снимок.");
  const params = new URLSearchParams({ instrumentId: String(input.instrumentId), timeframe: input.timeframe,
    fromUnix: String(input.fromUnix), toUnix: String(input.toUnix), limit: "50",
    includePartial: String(input.includePartial), includeCurrent: String(input.includeCurrent) });
  if (input.afterUnix !== undefined) params.set("afterUnix", String(input.afterUnix));
  if (input.snapshot) { params.set("snapshotEpoch", input.snapshot.epoch); params.set("snapshotRevision", input.snapshot.revision); }
  return `/v1/history/aggregates/${resource}?${params}`;
}

async function aggregateCommand<T>(path: string, method: "POST" | "PUT", body: unknown): Promise<T> {
  // Never retry a mutation automatically. The view retains the same idempotency
  // key across a lost history-job response and explicit retry.
  const response = await apiFetch(`/v1/history/aggregates${path}`, { method,
    headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  const payload = await response.json() as { error?: string; message?: string } & T;
  if (!response.ok) throw new Error(payload.message ?? payload.error ?? `HTTP ${response.status}`);
  return payload;
}
export function createAggregateHistory(input: { instrumentId: number; timeframes: readonly AggregateTimeframe[]; fromUnix: number; toUnix: number; idempotencyKey: string }): Promise<{ job: AggregateJob }> {
  return aggregateCommand("/jobs", "POST", input);
}
export function saveAggregateLive(instrumentId: number, timeframes: readonly AggregateTimeframe[], enabled: boolean): Promise<{ targets: AggregateTarget[] }> {
  return aggregateCommand(`/targets/${instrumentId}`, "PUT", { timeframes, enabled });
}
export function cancelAggregateHistory(id: string): Promise<{ job: AggregateJob }> {
  return aggregateCommand(`/jobs/${encodeURIComponent(id)}/cancel`, "POST", {});
}
