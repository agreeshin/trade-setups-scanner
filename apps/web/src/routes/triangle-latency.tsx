export interface DirectionalLiveStatus {
  algorithmVersion: "1" | "2"; state: string; running?: boolean; total?: number; ready?: number;
  waiting?: number; errors?: number; deferred?: number; targetUnix?: number; lastScanAt?: string;
  waitingReason?: string | null; pendingInstruments?: number; evaluationErrors?: number;
  warmupFrames?: { timeframe: string; requiredBars: number; startUnix: number }[];
  waitingFrames?: Record<string, number>; readyFrames?: Record<string, number>;
  liveBoundaryMs?: number | null;
  archiveLagMs?: number | null;
  archiveToEvaluationMs?: number | null;
  windowRefreshMs?: number | null;
  cpuRetryWaitMs?: number | null;
  batchEvaluationMs?: number | null;
  publicationLatency?: null | { samples: number; invalid: number; closeToCommitP95Ms: number | null;
    lastCloseToCommitMs: number | null; lastBatchWriteMs: number };
}

export function TriangleLatency({ status }: { status: DirectionalLiveStatus }) {
  const latency = status.publicationLatency;
  const ms = (value: number | null) => value === null ? "нет данных" : `${value} мс`;
  return <>
    {latency && latency.samples > 0 ? <>
      <p>От закрытия свечи до записи сигнала: p95 {ms(latency.closeToCommitP95Ms)} · цель ≤ 5 с · сигналов: {latency.samples}</p>
      {latency.invalid > 0 && <p>Некорректные отметки времени: {latency.invalid}. Проверьте часы сервера.</p>}
      <p className="text-muted-foreground">Последний сигнал: {ms(latency.lastCloseToCommitMs)}. Запись последней партии: {ms(latency.lastBatchWriteMs)}.</p>
    </> : <p className="text-muted-foreground">Задержка публикации: нет измерений.</p>}
    {status.liveBoundaryMs != null && status.archiveLagMs != null && <p className="text-muted-foreground">
      От закрытия до расчёта старших свечей: максимум {ms(status.archiveLagMs)} среди прочитанных из архива.
      {status.archiveToEvaluationMs != null && ` От этой отметки до начала оценки пакета: ${ms(status.archiveToEvaluationMs)} (включая ожидание CPU).`}
    </p>}
    {status.liveBoundaryMs != null && <p className="text-muted-foreground">Обработка границы свечи: {ms(status.liveBoundaryMs)}.
      {status.windowRefreshMs != null && ` Обновление окон: ${ms(status.windowRefreshMs)}.`}
      {status.cpuRetryWaitMs != null && ` Ожидание CPU: ${ms(status.cpuRetryWaitMs)}.`}
      {status.batchEvaluationMs != null && ` Расчёт пакета: ${ms(status.batchEvaluationMs)}.`}
    </p>}
  </>;
}
