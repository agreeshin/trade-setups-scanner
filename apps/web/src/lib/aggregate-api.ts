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
