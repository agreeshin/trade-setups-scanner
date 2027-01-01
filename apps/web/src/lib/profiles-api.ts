import { apiFetch } from "./platform-api";
import type { AlgorithmParams } from "./algorithm-parameters";

export class ProfileApiError extends Error {
  constructor(message: string, readonly status?: number) { super(message); }
}

export interface FixedAnalytics {
  direction: "long" | "short";
  tpPct: number | null;
  slPct: number | null;
  timeShiftMinutes: number;
  priceChangePct: number | null;
}

export interface FixedProfileStatus {
  state: "stopped" | "warming" | "partial" | "ready" | "error" | "waiting";
  ready: number;
  total: number;
  waiting: number;
  errors: number;
  detail?: unknown;
  lastScanAt?: string | null;
  updatedAt?: string;
}

export interface FixedProfile {
  id: number;
  algorithmId: string;
  label: string | null;
  algorithmVersion: string;
  params: AlgorithmParams;
  fixedAnalytics: FixedAnalytics | null;
  enabled: boolean;
  deleteRequested?: boolean;
  createdAt?: string;
  updatedAt?: string;
  status: FixedProfileStatus | null;
}

export interface FixedProfileBody {
  algorithmId: string;
  label?: string | null;
  algorithmVersion: string;
  params: AlgorithmParams;
  fixedAnalytics?: FixedAnalytics | null;
}

export interface ProfileSummary {
  id: string;
  kind: "adaptive" | "manual" | "fixed";
  /** Numeric profile id used by per-profile Telegram routes. */
  profileId?: number;
  algorithmId: string;
  source?: { studyId: number | null; generationId: number | null };
  minSetupsPerDay?: number;
  direction?: "long" | "short" | null;
  selectedCell?: { tpPct: number; slPct: number; rawR: number; meanR?: number; robustScore?: number } | null;
  meanExpectancy?: number | null;
  desiredRunning?: boolean;
  /** Adaptive/manual: slot status string. Fixed: the profile status object. */
  status?: string | FixedProfileStatus | null;
  activeStatus?: "active" | "inactive" | "error" | null;
  pendingStatus?: string | null;
  pendingError?: unknown;
  pendingGenerationId?: number | null;
  pendingStudyId?: number | null;
  activeGenerationId?: number | null;
  blockingReason?: string | null;
  liveReadinessSummary?: {
    generationId: number;
    totalInstruments: number;
    readyInstruments: number;
    waitingInstruments: number;
    waitingReasons: { reason: string; count: number }[];
    otherWaitingInstruments: number;
  } | null;
  updatedAt?: string;
  label?: string | null;
  algorithmVersion?: string;
  params?: AlgorithmParams;
  fixedAnalytics?: FixedAnalytics | null;
  enabled?: boolean;
}

export function fixedSummaryStatus(status: ProfileSummary["status"]): FixedProfileStatus | null {
  return status !== null && typeof status === "object" ? status : null;
}

async function request<T>(path: string, signal: AbortSignal, method = "GET", body?: unknown): Promise<T> {
  const response = await apiFetch(path, {
    method,
    signal,
    ...(body === undefined ? {} : { headers: { "content-type": "application/json" }, body: JSON.stringify(body) }),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null) as { error?: unknown; limit?: unknown } | null;
    const code = typeof detail?.error === "string" ? detail.error.slice(0, 160) : "";
    const limit = typeof detail?.limit === "number" ? ` Лимит: ${detail.limit}.` : "";
    throw new ProfileApiError(profileErrorText(code, limit) || `HTTP ${response.status}`, response.status);
  }
  return await response.json() as T;
}

const PROFILE_ERROR_TEXT: Record<string, string> = {
  profile_duplicate: "Профиль с такими же параметрами уже существует. Измените параметры копии.",
  profile_already_exists_for_study: "На основе этого исследования уже запущен профиль.",
  profile_running_limit: "Достигнут лимит одновременно работающих профилей.",
  profile_total: "Достигнут лимит общего числа профилей.",
  study_not_found: "Исследование не найдено или ещё не завершено.",
  study_generation_missing: "У исследования нет сохранённого результата для профиля.",
  study_generation_not_accepted: "Исследование не было принято: профиль можно создать только из принятого результата.",
  study_recommendation_missing: "У исследования нет сохранённой рекомендации TP/SL.",
  algorithm_live_not_supported: "Для этого алгоритма live-профили недоступны.",
  profile_not_found: "Профиль не найден или уже удалён.",
  invalid_profile_label: "Название профиля: от 1 до 120 символов без управляющих символов.",
};

export function profileErrorText(code: string, limit = ""): string {
  return PROFILE_ERROR_TEXT[code] ? `${PROFILE_ERROR_TEXT[code]}${limit}` : code ? `${code}${limit}` : "";
}

export const createManualProfile = (studyId: number, signal: AbortSignal) =>
  request<Record<string, unknown>>("/v1/adaptive-profiles/manual", signal, "POST", { studyId });

export const deleteManualProfile = (profileId: number, signal: AbortSignal) =>
  request<Record<string, unknown>>(`/v1/adaptive-profiles/${profileId}`, signal, "DELETE");

export async function listFixedProfiles(algorithmId: string | null, signal: AbortSignal): Promise<{ profiles: FixedProfile[] }> {
  const result = await request<{ profiles?: FixedProfile[] }>(`/v1/fixed-profiles${algorithmId ? `?algorithmId=${encodeURIComponent(algorithmId)}` : ""}`, signal);
  return { profiles: Array.isArray(result.profiles) ? result.profiles : [] };
}

export const createFixedProfile = (body: FixedProfileBody, signal: AbortSignal) =>
  request<FixedProfile>("/v1/fixed-profiles", signal, "POST", body);

export const updateFixedProfile = (id: number, body: FixedProfileBody, signal: AbortSignal) =>
  request<FixedProfile>(`/v1/fixed-profiles/${id}`, signal, "PUT", body);

export const setFixedProfileEnabled = (id: number, enabled: boolean, signal: AbortSignal) =>
  request<{ id: number; enabled: boolean }>(`/v1/fixed-profiles/${id}/${enabled ? "start" : "stop"}`, signal, "POST", {});

export const deleteFixedProfile = (id: number, signal: AbortSignal) =>
  request<{ id: number; status: string }>(`/v1/fixed-profiles/${id}`, signal, "DELETE");

export const profilePageSize = 50;
export function listProfileSummary(signal: AbortSignal, offset: number, active: boolean) {
  return request<{ profiles: ProfileSummary[]; total: number }>(`/v1/profiles?offset=${offset}&limit=${profilePageSize}&active=${active}`, signal);
}
