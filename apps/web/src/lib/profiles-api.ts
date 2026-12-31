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
  algorithmId: string;
  source?: { studyId: number | null; generationId: number | null };
  minSetupsPerDay?: number;
  direction?: "long" | "short" | null;
  selectedCell?: { tpPct: number; slPct: number; rawR: number; meanR?: number; robustScore?: number } | null;
  meanExpectancy?: number | null;
  desiredRunning?: boolean;
  status?: string | null;
  activeStatus?: "active" | "inactive" | "error" | null;
  pendingStatus?: string | null;
  pendingGenerationId?: number | null;
  activeGenerationId?: number | null;
  blockingReason?: string | null;
  liveReadinessSummary?: { waitingReasons?: { reason: string; count: number }[] } | null;
  updatedAt?: string;
  label?: string | null;
  algorithmVersion?: string;
  params?: AlgorithmParams;
  fixedAnalytics?: FixedAnalytics | null;
  enabled?: boolean;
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
    throw new ProfileApiError(code || `HTTP ${response.status}`, response.status);
  }
  return await response.json() as T;
}

export const createManualProfile = (studyId: number, signal: AbortSignal) =>
  request<Record<string, unknown>>("/v1/adaptive-profiles/manual", signal, "POST", { studyId });

export const deleteManualProfile = (profileId: number, signal: AbortSignal) =>
  request<Record<string, unknown>>(`/v1/adaptive-profiles/${profileId}`, signal, "DELETE");

export const listFixedProfiles = (algorithmId: string | null, signal: AbortSignal) =>
  request<{ profiles: FixedProfile[] }>(`/v1/fixed-profiles${algorithmId ? `?algorithmId=${encodeURIComponent(algorithmId)}` : ""}`, signal);

export const createFixedProfile = (body: FixedProfileBody, signal: AbortSignal) =>
  request<FixedProfile>("/v1/fixed-profiles", signal, "POST", body);

export const updateFixedProfile = (id: number, body: FixedProfileBody, signal: AbortSignal) =>
  request<FixedProfile>(`/v1/fixed-profiles/${id}`, signal, "PUT", body);

export const setFixedProfileEnabled = (id: number, enabled: boolean, signal: AbortSignal) =>
  request<{ id: number; enabled: boolean }>(`/v1/fixed-profiles/${id}/${enabled ? "start" : "stop"}`, signal, "POST", {});

export const deleteFixedProfile = (id: number, signal: AbortSignal) =>
  request<{ id: number; status: string }>(`/v1/fixed-profiles/${id}`, signal, "DELETE");

export const listProfileSummary = (signal: AbortSignal) =>
  request<{ profiles: ProfileSummary[] }>("/v1/profiles", signal);
