export type RawPhaseStatus = "pending" | "throttled" | "queued" | "running" | "cancel_requested" | "done" | "failed" | "cancelled";
export type HtfPhaseStatus = "waiting_raw" | "pending" | "throttled" | "queued" | "running" | "done" | "failed" | "cancelled";
export interface BackfillPipeline {
  version: 1;
  status: "pending" | "running" | "done" | "failed" | "cancelled";
  totalInstruments: number;
  completedInstruments: number;
  timeframes: string[];
  raw: Record<RawPhaseStatus, number>;
  htf: Record<HtfPhaseStatus, number>;
}
export interface BackfillPlanRow {
  id: number; fromUnix: number; toUnix: number; status: "active" | "completed" | "cancelled";
  retryOfPlanId?: number | null;
  retryPlanId?: number | null;
  retryEligible?: boolean;
  failedInstruments?: number;
  counts: { total: number; pending: number; enqueued: number; failed: number; cancelled: number };
  activeJobs: number; createdAt: string; updatedAt: string;
  pipeline?: BackfillPipeline | null;
}
export interface BackfillPlanItemsPage {
  items: {
    instrumentId: number; dispatchStatus: string; rawStatus: RawPhaseStatus; htfStatus: HtfPhaseStatus;
    rawJobId: number | null; aggregationJobId: string | null; rawError: string | null; htfError: string | null;
    aggregationCursorUnix: number | null;
  }[];
  nextAfterInstrumentId: number | null;
}

export function canRetryFailedHistoryPlan(plan: BackfillPlanRow): boolean {
  const pipeline = plan.pipeline;
  if (!plan.retryEligible || plan.retryPlanId || plan.status !== "completed" || pipeline?.status !== "failed"
    || pipeline.version !== 1 || !plan.failedInstruments || plan.activeJobs !== 0) return false;
  const rawOutstanding = pipeline.raw.pending + pipeline.raw.throttled + pipeline.raw.queued + pipeline.raw.running + pipeline.raw.cancel_requested;
  const htfOutstanding = pipeline.htf.waiting_raw + pipeline.htf.pending + pipeline.htf.throttled + pipeline.htf.queued + pipeline.htf.running;
  return rawOutstanding === 0 && htfOutstanding === 0;
}
export interface PendingHistoryCommand {
  instrumentIds: number[]; fromUnix: number; toUnix: number; idempotencyKey: string;
}

// One metadata-only command per browser tab, retained across reload/uncertain ACK
// until confirmation or explicit new intent. No history of commands or market data.
export const PENDING_HISTORY_COMMAND_KEY = "history.pending-command.v1";
const MAX_PENDING_BYTES = 16384;
function checkedCommand(value: unknown): PendingHistoryCommand {
  if (!value || typeof value !== "object") throw new Error("Сохранённая команда истории повреждена. Явно выберите новую команду, если повтор больше не нужен.");
  const request = value as Partial<PendingHistoryCommand>;
  const unix = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0 && n <= 253402300740 && n % 60 === 0;
  if (!Array.isArray(request.instrumentIds) || !request.instrumentIds.length || request.instrumentIds.length > 1000
    || request.instrumentIds.some((id) => !Number.isSafeInteger(id) || id < 1 || id > 2147483647)
    || new Set(request.instrumentIds).size !== request.instrumentIds.length
    || !unix(request.fromUnix) || !unix(request.toUnix) || request.toUnix <= request.fromUnix
    || typeof request.idempotencyKey !== "string" || !/^[A-Za-z0-9._:-]{1,128}$/.test(request.idempotencyKey)) {
    throw new Error("Сохранённая команда истории повреждена. Явно выберите новую команду, если повтор больше не нужен.");
  }
  return { instrumentIds: [...request.instrumentIds], fromUnix: request.fromUnix, toUnix: request.toUnix, idempotencyKey: request.idempotencyKey };
}
export function readPendingHistoryCommand(): PendingHistoryCommand | null {
  const stored = sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY);
  if (stored === null) return null;
  if (stored.length > MAX_PENDING_BYTES) throw new Error("Сохранённая команда истории превышает допустимый размер. Явно выберите новую команду.");
  let value: unknown;
  try { value = JSON.parse(stored) as unknown; }
  catch { throw new Error("Сохранённая команда истории повреждена. Явно выберите новую команду, если повтор больше не нужен."); }
  return checkedCommand(value);
}
export function savePendingHistoryCommand(command: PendingHistoryCommand): void {
  const current = readPendingHistoryCommand();
  if (current && JSON.stringify(current) !== JSON.stringify(command)) throw new Error("Сначала повторите неподтверждённую команду или явно выберите новую.");
  const stored = JSON.stringify(checkedCommand(command));
  if (stored.length > MAX_PENDING_BYTES) throw new Error("Команда истории превышает допустимый размер.");
  // If storage is unavailable, fail before POST: a reload must not lose identity.
  sessionStorage.setItem(PENDING_HISTORY_COMMAND_KEY, stored);
}
export function clearPendingHistoryCommand(acknowledgedKey?: string): void {
  if (acknowledgedKey !== undefined && readPendingHistoryCommand()?.idempotencyKey !== acknowledgedKey) return;
  sessionStorage.removeItem(PENDING_HISTORY_COMMAND_KEY);
}
