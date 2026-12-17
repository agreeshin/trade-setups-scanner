import { apiFetch } from "./platform-api";
import { isStatus as isMaintenanceStatus } from "./continuous-maintenance-api";
import type { OptimizationSpec } from "./optimization-api";
import { isTrendBlendLambda } from "./optimization-api";

// The server fixes dates and maturity at actual execution. Never manufacture them in a browser loop.
export type ContinuousStudySpec = Omit<OptimizationSpec, "fromUnix" | "toUnix" | "minSetupsPerDay" | "setupMaturity">;
export const MAX_CONTINUOUS_THRESHOLDS = 64;
export const MAX_CONTINUOUS_LOOKBACK_DAYS = 3660;
export const MIN_CONTINUOUS_LOOKBACK_DAYS = 60 / 86400;
export function isContinuousLookbackDays(days: number): boolean {
  const seconds = days * 86400;
  return Number.isFinite(days) && seconds >= 60 && seconds <= MAX_CONTINUOUS_LOOKBACK_DAYS * 86400 && Number.isInteger(seconds);
}
export interface ContinuousConfig {
  lookbackDays: number;
  minSetupsPerDay: number[];
  minMeanExpectancy: number;
  adaptiveEnabled: boolean;
  study: ContinuousStudySpec;
}
export interface RecommendedCell {
  tpPct: number;
  slPct: number;
  rawR: number;
  meanR: number;
  robustScore: number;
  forecastR?: number;
  forecastMatrixR?: number;
  blendR?: number; blendMatrixR?: number;
}
export interface LiveReadinessSummary {
  generationId: number;
  totalInstruments: number;
  readyInstruments: number;
  waitingInstruments: number;
  waitingReasons: { reason: string; count: number }[];
  otherWaitingInstruments: number;
}
export interface ContinuousSlot {
  id: number;
  minSetupsPerDay: number;
  status: string;
  activeGenerationId: number | null;
  // Optional only for rollout compatibility; absence is unknown, never implicitly ready.
  activeStatus?: "active" | "inactive" | "error";
  pendingGenerationId?: number | null;
  pendingStatus?: string | null;
  /** Unix seconds at the CLOSED minute boundary, not candle-open time. */
  readinessFrontier?: number | null;
  /** Opaque serde_json::Value from response.json(); do not assume an error-object schema. */
  pendingError?: unknown;
  liveWatermark?: number | null;
  /** Active-generation initialization coverage; absence is unknown, never all-ready. */
  liveReadinessSummary?: LiveReadinessSummary | null;
  /** Optional for old-API detection; null means no corresponding generation. */
  runningStudyId?: number | null;
  finalizedGenerationId?: number | null;
  activeStudyId?: number | null;
  pendingStudyId?: number | null;
  /** Last fully finalized continuous result, not search-stage completion. */
  studyId: number | null;
  meanExpectancy: number | null;
  /** Producing study mode, not editable config; meanExpectancy remains the period mean. */
  trendMode?: "mean" | "forecast" | "blend" | null;
  trendBlendLambda?: number | null;
  selectedCell: RecommendedCell | null;
  updatedAt: string;
}
export interface ContinuousProcess {
  // The unconfigured detail response has no persisted owner yet.
  ownerId?: string;
  desiredRunning?: boolean;
  /** Missing together on older servers means no user pause; independent of errors/maintenance. */
  pauseRequested?: boolean;
  pauseState?: "pausing" | "paused" | null;
  algorithmId: string;
  status: "stopped" | "running" | "stopping" | "error";
  configRevision: number;
  config: ContinuousConfig | null;
  pendingConfig?: ContinuousConfig | null;
  activeStudyId: number | null;
  phase: string | null;
  error: { code: string; message: string } | null;
  slots: ContinuousSlot[];
}

/** Research work only: profile replacement/readiness has its own observer. */
export function isContinuousWorkActive(process: ContinuousProcess | null): boolean {
  // A completed user pause retains desired-running intent, but has no research left to observe quickly.
  if (process?.status === "running" && process.pauseState === "paused" && process.activeStudyId === null) return false;
  return process !== null && (process.desiredRunning === true || process.status !== "stopped" || process.activeStudyId !== null);
}

export class ContinuousApiError extends Error {
  constructor(message: string, readonly status?: number) { super(message); }
}

function isLiveReadinessSummary(value: unknown): value is LiveReadinessSummary {
  if (value === null || typeof value !== "object") return false;
  const summary = value as LiveReadinessSummary;
  const count = (number: unknown): number is number => typeof number === "number" && Number.isSafeInteger(number) && number >= 0;
  return count(summary.generationId) && summary.generationId > 0
    && count(summary.totalInstruments) && count(summary.readyInstruments) && count(summary.waitingInstruments) && count(summary.otherWaitingInstruments)
    && summary.readyInstruments + summary.waitingInstruments === summary.totalInstruments
    && Array.isArray(summary.waitingReasons) && summary.waitingReasons.length <= 8
    && summary.waitingReasons.every((entry) => entry !== null && typeof entry === "object" && typeof entry.reason === "string" && entry.reason.trim().length > 0 && count(entry.count))
    && summary.waitingReasons.reduce((total, entry) => total + entry.count, summary.otherWaitingInstruments) === summary.waitingInstruments;
}

function isProcess(value: unknown): value is ContinuousProcess {
  if (value === null || typeof value !== "object") return false;
  const process = value as Partial<ContinuousProcess>;
  const validPause = process.pauseRequested === undefined && process.pauseState === undefined
    || process.pauseRequested === false && process.pauseState === null
    || process.pauseRequested === true && (process.pauseState === "pausing" || process.pauseState === "paused");
  const nullableId = (id: unknown) => id === null || (typeof id === "number" && Number.isSafeInteger(id) && id > 0);
  const optionalClosedBoundary = (time: unknown) => time === undefined || time === null || (typeof time === "number"
    && Number.isSafeInteger(time) && time >= 0 && time % 60 === 0 && Number.isFinite(new Date(time * 1000).getTime()));
  const config = process.config;
  const validConfig = config === null || (config !== undefined && typeof config === "object" && typeof config.adaptiveEnabled === "boolean"
    && isContinuousLookbackDays(config.lookbackDays) && Number.isFinite(config.minMeanExpectancy)
    && Array.isArray(config.minSetupsPerDay) && config.minSetupsPerDay.length > 0 && config.minSetupsPerDay.length <= MAX_CONTINUOUS_THRESHOLDS
    && new Set(config.minSetupsPerDay).size === config.minSetupsPerDay.length && config.minSetupsPerDay.every((threshold) => typeof threshold === "number" && Number.isFinite(threshold) && threshold >= 0)
    && config.study !== null && typeof config.study === "object" && config.study.algorithmId === process.algorithmId
    && (config.study.trendMode === undefined || config.study.trendMode === "mean" || config.study.trendMode === "forecast" || config.study.trendMode === "blend")
    && (config.study.trendBlendLambda === undefined || isTrendBlendLambda(config.study.trendBlendLambda))
    && (config.study.minForecastExpectancy === undefined || (Number.isFinite(config.study.minForecastExpectancy) && config.study.minForecastExpectancy >= 0 && config.study.minForecastExpectancy <= 100))
    && (config.study.trendBendDays === undefined || ["7", "14", "30", "linear"].includes(config.study.trendBendDays))
    && Array.isArray(config.study.instruments) && (config.study.direction === "short" || config.study.direction === "long"));
  return typeof process.algorithmId === "string" && ["stopped", "running", "stopping", "error"].includes(process.status ?? "")
    && (process.desiredRunning === undefined || typeof process.desiredRunning === "boolean")
    && validPause
    && Number.isSafeInteger(process.configRevision) && validConfig && nullableId(process.activeStudyId)
    && (process.phase === null || typeof process.phase === "string")
    && (process.error === null || (process.error !== undefined && typeof process.error === "object" && typeof process.error.code === "string" && typeof process.error.message === "string"))
    && Array.isArray(process.slots) && process.slots.every((slot) => slot !== null && typeof slot === "object"
      && Number.isSafeInteger(slot.id) && slot.id > 0 && typeof slot.status === "string" && Number.isFinite(slot.minSetupsPerDay) && nullableId(slot.activeGenerationId) && nullableId(slot.studyId)
      && (slot.activeStatus === undefined || slot.activeStatus === "active" || slot.activeStatus === "inactive" || slot.activeStatus === "error")
      && (slot.pendingGenerationId === undefined || nullableId(slot.pendingGenerationId))
      && [slot.runningStudyId, slot.finalizedGenerationId, slot.activeStudyId, slot.pendingStudyId].every((id) => id === undefined || nullableId(id))
      && (slot.pendingStatus === undefined || slot.pendingStatus === null || typeof slot.pendingStatus === "string")
      && optionalClosedBoundary(slot.readinessFrontier) && optionalClosedBoundary(slot.liveWatermark)
      && (slot.liveReadinessSummary == null || isLiveReadinessSummary(slot.liveReadinessSummary))
      && (slot.meanExpectancy === null || Number.isFinite(slot.meanExpectancy))
      && (slot.trendMode == null || slot.trendMode === "mean" || slot.trendMode === "forecast" || slot.trendMode === "blend")
      && (slot.trendBlendLambda == null || isTrendBlendLambda(slot.trendBlendLambda))
      && typeof slot.updatedAt === "string" && Number.isFinite(Date.parse(slot.updatedAt))
      && (slot.selectedCell === null || (typeof slot.selectedCell === "object" && slot.selectedCell !== undefined
        && [slot.selectedCell.tpPct, slot.selectedCell.slPct, slot.selectedCell.rawR, slot.selectedCell.meanR, slot.selectedCell.robustScore].every(Number.isFinite)
        && ((slot.selectedCell.forecastR === undefined && slot.selectedCell.forecastMatrixR === undefined)
          || (Number.isFinite(slot.selectedCell.forecastR) && Number.isFinite(slot.selectedCell.forecastMatrixR))))));
}

async function request(path: string, signal: AbortSignal, method = "GET", config?: ContinuousConfig): Promise<unknown> {
  const response = await apiFetch(path, { method, signal, ...(config ? { headers: { "content-type": "application/json" }, body: JSON.stringify(config) } : {}) });
  if (!response.ok) {
    if (response.status === 404 || response.status === 501) throw new ContinuousApiError("Непрерывные исследования пока недоступны на сервере. Ручная оптимизация и постоянный live остаются доступны.", response.status);
    const detail = await response.json().catch(() => null) as { message?: unknown; error?: unknown } | null;
    const reason = typeof detail?.message === "string" ? detail.message.slice(0, 300) : null;
    throw new ContinuousApiError(`${response.status === 409 ? "Состояние процесса изменилось. Обновите статус перед повтором." : `Не удалось выполнить команду непрерывного исследования: HTTP ${response.status}.`}${reason ? ` ${reason}` : ""}`, response.status);
  }
  return response.json() as Promise<unknown>;
}

const processPath = (algorithmId: string) => `/v1/continuous-studies/${encodeURIComponent(algorithmId)}`;
async function processRequest(algorithmId: string, signal: AbortSignal, method = "GET", config?: ContinuousConfig, action = ""): Promise<ContinuousProcess> {
  const value = await request(`${processPath(algorithmId)}${action}`, signal, method, config);
  if (!isProcess(value) || value.algorithmId !== algorithmId) throw new ContinuousApiError("Сервер вернул неподдерживаемый статус непрерывного исследования. Управление недоступно до обновления статуса.");
  return value;
}
export async function listContinuousStudies(algorithmId: string, signal: AbortSignal) {
  const value = await request(`/v1/continuous-studies?${new URLSearchParams({ algorithmId })}`, signal);
  if (value === null || typeof value !== "object" || !("processes" in value) || !Array.isArray(value.processes) || !value.processes.every(isProcess)) {
    throw new ContinuousApiError("Сервер не поддерживает контракт непрерывных исследований. Ручная оптимизация и постоянный live остаются доступны.");
  }
  const maintenance = "maintenance" in value ? value.maintenance : undefined;
  if (maintenance !== undefined && !isMaintenanceStatus(maintenance)) {
    throw new ContinuousApiError("Не удалось подтвердить состояние обслуживания непрерывных исследований.");
  }
  return { processes: value.processes.filter((process) => process.algorithmId === algorithmId), admissionPaused: maintenance?.admissionPaused };
}
export const getContinuousStudy = (algorithmId: string, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal);
export const saveContinuousStudy = (algorithmId: string, config: ContinuousConfig, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal, "PUT", config);
export const startContinuousStudy = (algorithmId: string, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal, "POST", undefined, "/start");
export const pauseContinuousStudy = (algorithmId: string, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal, "POST", undefined, "/pause");
export const stopContinuousStudy = (algorithmId: string, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal, "POST", undefined, "/stop");
export const retryContinuousRecovery = (algorithmId: string, signal: AbortSignal): Promise<ContinuousProcess> => processRequest(algorithmId, signal, "POST", undefined, "/recovery/retry");
