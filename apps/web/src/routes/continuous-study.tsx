import { useEffect, useId, useRef, useState, type FormEvent, type ReactNode } from "react";
import { CircleCheck, Pause, Play, RefreshCw, Send, Settings, Square, Trash2 } from "lucide-react";
import type { AdaptiveProfilesController } from "./use-adaptive-profiles";
import type { AdaptiveProfile } from "../lib/adaptive-profiles-api";
import { Alert } from "../components/ui/alert";
import { Badge, type BadgeVariant } from "../components/ui/badge";
import { useToast } from "../components/ui/toast";
import { Button } from "../components/ui/button";
import { Switch } from "../components/ui/switch";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { InfoNote } from "../components/ui/info-note";
import { IconButton } from "../components/ui/icon-button";
import { Tooltip } from "../components/ui/tooltip";
import { Spinner } from "../components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { effectiveTimezone, formatIsoDateTime, formatUnix } from "../lib/datetime-format";
import { fetchPlatform } from "../lib/platform-api";
import { MAX_CONTINUOUS_LOOKBACK_DAYS, MIN_CONTINUOUS_LOOKBACK_DAYS, type ContinuousProcess, type ContinuousSlot, type LiveReadinessSummary } from "../lib/continuous-api";
import { getOptimizationDraft } from "../lib/optimization-api";
import { restoreForecastRecipeDraft } from "../lib/forecast-recipe";
import { ANALYTICS_BASELINE, ANALYTICS_SEARCH_FIELDS, buildContinuousConfig, initialDomains, initialScope, restoreDomains, restoreStudyDirection, type ContinuousDraft, type ScopeDraft } from "./optimization-form";
import { OptimizationFields } from "./optimization-fields";
import type { CatalogInstrument } from "./instrument-picker";
import { algorithmDisplayName, errorText, type Algorithm } from "./platform-controls";
import { effectiveTelegram, ProfileTelegramDialog, useTelegramRegistry, type ProfileTelegramTarget } from "./telegram-channels";
import type { ContinuousController } from "./use-continuous-study";
import { applyOptimizationDraftScope, createOptimizationDraft, restoreOptimizationDraft, useOptimizationDraftSave, type OptimizationFormDraft } from "./optimization-draft";

const statuses = { stopped: "Остановлено", running: "Непрерывное исследование включено", stopping: "Останавливается", error: "Ошибка непрерывного исследования" };
const phases: Record<string, string> = { queued: "Ждёт очереди", idle: "Ожидание следующего исследования", research: "Исследование", searching: "Поиск параметров", acquiring: "Подготовка снимка", replay: "Служебный replay", analytics: "Аналитика сохранённого набора", cleanup: "Очистка незавершённых данных" };
const phaseVariants: Record<string, BadgeVariant> = { queued: "neutral", idle: "neutral", research: "info", searching: "info", acquiring: "info", replay: "info", analytics: "info", cleanup: "warning" };
function phaseVariant(process: ContinuousProcess): BadgeVariant {
  if (process.status === "error") return "danger";
  if (process.status === "stopping") return "warning";
  if (process.status === "stopped") return "neutral";
  return process.phase && Object.hasOwn(phaseVariants, process.phase) ? phaseVariants[process.phase]! : "neutral";
}
const pendingStatuses: Record<string, string> = { warming: "Инициализация live по текущим данным", ready: "Готов к переключению · ещё не действует", error: "Ошибка инициализации live" };
const closedTime = (time: number) => `${formatUnix(time)} (${effectiveTimezone()})`;
const waitingReasonLabels: Record<string, string> = {
  insufficient_history: "Недостаточно истории", history_missing: "Недостаточно истории", waiting_tail: "Ожидание свежих закрытых минут",
  waiting_data: "Ожидание данных", recent_gap: "Пропуски последних минут", gap_tolerance: "Превышен допуск пропусков",
  missing_price_reference: "Нет опорной цены", waiting_resource: "Ожидание ресурса", instrument_unavailable: "Инструмент недоступен",
  readiness_unknown: "Готовность неизвестна", unknown: "Готовность неизвестна",
};
function waitingReasonLabel(reason: string): string {
  if (Object.hasOwn(waitingReasonLabels, reason)) return waitingReasonLabels[reason]!;
  return `Другая причина: ${reason.slice(0, 120).replace(/\s+/g, " ")}${reason.length > 120 ? "…" : ""}`;
}

function invalidReadinessCounts(summary: LiveReadinessSummary | null | undefined): boolean {
  if (!summary) return false;
  const counts = [summary.totalInstruments, summary.readyInstruments, summary.waitingInstruments, summary.otherWaitingInstruments, ...summary.waitingReasons.map((entry) => entry.count)];
  return summary.totalInstruments <= 0 || counts.some((count) => !Number.isSafeInteger(count) || count < 0)
    || summary.readyInstruments + summary.waitingInstruments !== summary.totalInstruments
    || summary.waitingReasons.reduce((total, entry) => total + entry.count, summary.otherWaitingInstruments) !== summary.waitingInstruments;
}

function SlotReadiness({ slot, invalid }: { slot: ContinuousSlot; invalid: boolean }) {
  const summary = slot.liveReadinessSummary;
  if (!summary || invalid || slot.activeGenerationId === null || slot.activeStatus === "inactive" || slot.activeStatus === "error" || summary.generationId !== slot.activeGenerationId) return <span>Готовность инструментов неизвестна.</span>;
  const shown = [...summary.waitingReasons].filter((entry) => entry.count > 0).sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason)).slice(0, 3);
  const other = summary.waitingInstruments - shown.reduce((total, entry) => total + entry.count, 0);
  return <div className="grid gap-1">
    <span>Готовы {summary.readyInstruments} из {summary.totalInstruments} · ожидают {summary.waitingInstruments}</span>
    {summary.waitingInstruments > 0 && <>
      <ul aria-label="Причины ожидания инструментов" className="grid gap-1">
        {shown.map((entry, index) => <li key={index} className="break-words">{waitingReasonLabel(entry.reason)}: {entry.count}</li>)}
        {other > 0 && <li>Другие причины ожидания: {other}</li>}
      </ul>
      <span>Ожидающие инструменты остаются в наборе и подключаются к тому же поколению после инициализации.</span>
    </>}
    <span className="text-muted-foreground">Это готовность инициализации, не подтверждение формирования или доставки сигналов.</span>
  </div>;
}

function hasCurrentCandidate(slot: ContinuousSlot): boolean {
  // The server may retain attempt metadata after promotion; do not revive that candidate.
  if (slot.activeStatus === "active" && slot.activeGenerationId !== null && slot.pendingGenerationId === slot.activeGenerationId) return false;
  return slot.pendingGenerationId != null;
}

function currentCandidateError(slot: ContinuousSlot): string | null {
  if (!hasCurrentCandidate(slot) || slot.pendingStatus === "ready") return null;
  return pendingErrorMessage(slot.pendingError) ?? (slot.pendingStatus === "error" ? "Описание ошибки не передано." : null);
}

/** Only a consistent summary of the incumbent generation may drive the short label. */
function trustedReadiness(slot: ContinuousSlot): LiveReadinessSummary | null {
  const summary = slot.liveReadinessSummary;
  if (!summary || invalidReadinessCounts(summary) || slot.activeGenerationId === null || summary.generationId !== slot.activeGenerationId) return null;
  return summary;
}

function liveStatus(slot: ContinuousSlot): { label: string; variant: BadgeVariant } {
  if (slot.activeStatus === "error") return { label: "Ошибка", variant: "danger" };
  if (slot.activeGenerationId !== null && slot.activeStatus === "active") {
    const summary = trustedReadiness(slot);
    if (summary && summary.totalInstruments > 0 && summary.readyInstruments < summary.totalInstruments) {
      return { label: `Активны ${summary.readyInstruments} из ${summary.totalInstruments}`, variant: "warning" };
    }
    return { label: "Активно", variant: "success" };
  }
  if (hasCurrentCandidate(slot) && slot.pendingStatus === "ready") return { label: "Ожидает", variant: "warning" };
  if (["error", "failed"].includes(slot.status) || currentCandidateError(slot) !== null) return { label: "Ошибка", variant: "danger" };
  if (slot.status === "stopping") return { label: "Останавливается", variant: "warning" };
  if (slot.status === "stopped") return { label: "Остановлен", variant: "warning" };
  if (slot.pendingStatus === "warming" || slot.status === "warming") {
    const summary = trustedReadiness(slot);
    if (summary && summary.totalInstruments > 0) return { label: `Прогрев ${summary.readyInstruments}/${summary.totalInstruments}`, variant: "warning" };
    return { label: "Идёт инициализация", variant: "warning" };
  }
  if (hasCurrentCandidate(slot)) return { label: "Ожидает", variant: "warning" };
  if ((slot.activeGenerationId !== null && slot.activeStatus === "inactive") || ["inactive", "nonpass", "rejected", "no_winner"].includes(slot.status)) return { label: "Неактивно", variant: "warning" };
  if (slot.activeGenerationId !== null) return { label: "Состояние live неизвестно (старый API)", variant: "warning" };
  if (["idle", "pending", "running", "researching", "queued", "research", "acquiring", "replay", "analytics", "cleanup"].includes(slot.status)) return { label: "Ожидает", variant: "warning" };
  return { label: "Нет действующего поколения", variant: "warning" };
}

function liveProblems(slot: ContinuousSlot, available: boolean, invalidCounts: boolean): string[] {
  // Render-local, at most seven bounded descriptions; no diagnostic history is retained.
  const problems: string[] = [];
  if (!available) problems.push("Актуальность снимка не подтверждена. Показано последнее известное состояние live.");
  if (["error", "failed"].includes(slot.status) && !(slot.activeGenerationId !== null && slot.activeStatus === "active")
    && !(hasCurrentCandidate(slot) && slot.pendingStatus === "ready")) problems.push(`Техническая ошибка профиля (status=${slot.status}).`);
  if (slot.activeStatus === "error") problems.push("Ошибка действующего live (activeStatus=error).");
  const candidateError = currentCandidateError(slot);
  if (candidateError !== null) problems.push(`Ошибка инициализации live${slot.pendingStatus === "error" ? " (pendingStatus=error)" : ""}: ${candidateError}`);
  const summary = slot.liveReadinessSummary;
  if (summary && slot.activeGenerationId !== null && summary.generationId !== slot.activeGenerationId) problems.push(`Сводка готовности относится к поколению #${summary.generationId} вместо действующего поколения #${slot.activeGenerationId}.`);
  if (summary && invalidCounts) problems.push(`Некорректные числа готовности: всего ${summary.totalInstruments}, готовы ${summary.readyInstruments}, ожидают ${summary.waitingInstruments}; counts или сумма причин ожидания несогласованы.`);
  return problems;
}

function SlotIncumbent({ slot, available }: { slot: ContinuousSlot; available: boolean }) {
  const absent = slot.activeGenerationId === null;
  const status = liveStatus(slot);
  const invalidCounts = invalidReadinessCounts(slot.liveReadinessSummary);
  const problems = liveProblems(slot, available, invalidCounts);
  return <Tooltip content={<div className="grid gap-2">
    {problems.length > 0 && <Alert variant="destructive" role="alert" className="break-words">
      <ul aria-label="Проблемы адаптивного live" className="grid gap-1">{problems.map((problem) => <li key={problem}>{problem}</li>)}</ul>
    </Alert>}
    {absent ? <span>Адаптивные сигналы этого профиля не формируются.</span> : <>
      <span>{slot.activeStudyId == null ? "Исследование действующего поколения неизвестно" : `Источник метрик и рекомендации: исследование #${slot.activeStudyId} · поколение #${slot.activeGenerationId}`}</span>
      <span>Принятое поколение сохранено</span>
    </>}
    <SlotReadiness slot={slot} invalid={invalidCounts} />
    {!absent && <span>{slot.liveWatermark == null ? "Watermark переключения неизвестен" : `Watermark переключения: ${closedTime(slot.liveWatermark)}`}</span>}
  </div>}>
    <button type="button" className="inline-flex cursor-help flex-wrap items-center gap-1 rounded-lg text-left focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2">
      {!absent ? <span>{`${slot.activeStatus === "active" ? "Действующее" : "Принятое"} поколение #${slot.activeGenerationId}`}</span>
        : status.label !== "Нет действующего поколения" && <span>Нет действующего поколения</span>}
      <Badge variant={status.variant} className="whitespace-normal text-left">{status.label}</Badge>
    </button>
  </Tooltip>;
}

export function pendingErrorMessage(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value === "string" && value.trim()) return value.slice(0, 300);
  if (typeof value === "object" && !Array.isArray(value)) {
    const detail = value as { code?: unknown; message?: unknown };
    if (detail.code === "native_adaptive_controller_unavailable") return "адаптивное сканирование для этого алгоритма недоступно.";
    const parts = [typeof detail.code === "string" ? detail.code.slice(0, 80) : "", typeof detail.message === "string" ? detail.message.slice(0, 300) : ""].filter(Boolean);
    if (parts.length) return parts.join(": ");
  }
  // serde_json::Value can be a scalar/array too; never dump opaque payload or invent readiness.
  return "Сервер не передал текстовое описание ошибки.";
}

const BLOCKING_REASON_TEXT: Record<string, string> = {
  global_live_disabled: "Общий live выключен",
  adaptive_permission_disabled: "Адаптивный live не разрешён",
  native_activation_authority_cut_closed: "Активация native-профиля пока закрыта: профиль сохранён остановленным",
};
export const blockingReasonText = (reason: string): string => BLOCKING_REASON_TEXT[reason] ?? reason.slice(0, 120);

function SlotPending({ slot }: { slot: AdaptiveProfile }) {
  const legacy = slot.pendingGenerationId === undefined && slot.pendingStatus === undefined;
  const current = hasCurrentCandidate(slot);
  const historicalExhausted = !current && slot.pendingGenerationId === null && slot.initializationStatus === "exhausted"
    && (slot.pendingStatus === "error" || slot.pendingError != null);
  const absent = !historicalExhausted && ((slot.pendingGenerationId === null && slot.pendingStatus === null)
    || (slot.activeGenerationId !== null && slot.activeStatus === "active" && slot.pendingGenerationId === slot.activeGenerationId));
  const historicalError = historicalExhausted ? pendingErrorMessage(slot.pendingError) : null;
  const error = currentCandidateError(slot);
  return <div className="grid gap-1 text-xs">
    {current && slot.pendingGenerationId != null && <span className="text-sm">Кандидат #{slot.pendingGenerationId}</span>}
    {current && slot.pendingStudyId != null && <span>Исследование кандидата #{slot.pendingStudyId}</span>}
    {historicalExhausted ? <>
      <span className="font-medium text-warning">Последний кандидат исчерпал попытки</span>
      <span>Принятая версия: поколение #{slot.acceptedGenerationId} · попытки {slot.pendingAttempts}/{slot.attemptLimit}</span>
      <span>Последнее изменение: {formatIsoDateTime(slot.updatedAt)}</span>
      {slot.activeGenerationId === null && <span className="text-warning">Действующего live-поколения нет.</span>}
      {historicalError && <p role="alert" className="text-warning">Последняя сохранённая ошибка: {historicalError}</p>}
    </> : absent ? <span>Нет кандидата на замену</span> : slot.pendingStatus === "error" ? <span className="text-danger">Ошибка инициализации live</span>
      : <Badge variant={slot.pendingStatus === "warming" ? "info" : slot.pendingStatus === "ready" ? "success" : "neutral"}>{legacy ? "Статус инициализации live неизвестен (старый API)" : slot.pendingStatus ? Object.hasOwn(pendingStatuses, slot.pendingStatus) ? pendingStatuses[slot.pendingStatus] : `Состояние кандидата: ${slot.pendingStatus.slice(0, 120)}` : "Статус инициализации live неизвестен"}</Badge>}
    {!legacy && current && <span>{slot.readinessFrontier === undefined ? "Граница готовности неизвестна" : slot.readinessFrontier === null ? "Граница готовности ещё не подтверждена" : `Граница готовности (закрытие минуты): ${closedTime(slot.readinessFrontier)}`}</span>}
    {error && <p role="alert" className="text-danger">Ошибка кандидата: {error}</p>}
  </div>;
}

function SlotResearch({ slot }: { slot: ContinuousSlot }) {
  return slot.studyId === null ? <span className="text-xs text-muted-foreground">Исследование принятой версии неизвестно</span>
    : <Badge variant="success">Исследование #{slot.studyId} принято</Badge>;
}


function SlotMatrixMean({ slot }: { slot: ContinuousSlot }) {
  if (slot.meanExpectancy === null) return <>—</>;
  const forecastShare = slot.trendMode === "blend" && slot.trendBlendLambda != null ? Math.round(slot.trendBlendLambda * 100) : null;
  const marker = forecastShare === null ? slot.trendMode : `blend · ${100 - forecastShare}/${forecastShare}`;
  return <>{`${slot.meanExpectancy.toFixed(2)} R`}{marker != null && <span className="text-xs text-muted-foreground">{` · ${marker}`}</span>}</>;
}

export function AdaptiveLive({ controller }: { controller: AdaptiveProfilesController }) {
  const savedPermission = controller.permission ?? false;
  const [draft, setDraft] = useState<boolean | null>(null);
  const [saved, setSaved] = useState(false);
  const enabled = draft ?? savedPermission;
  const accepted = controller.page?.profiles.filter((profile) => profile.activeStatus === "active").length ?? 0;
  return <div className="grid gap-3">
    <div className="flex items-center gap-2"><label className="flex items-center gap-2 text-sm"><Switch checked={enabled} disabled={!controller.available || controller.permissionBusy} onCheckedChange={(checked) => { setDraft(checked); setSaved(false); }} />Разрешить адаптивное live-сканирование</label>
    <InfoNote>Отдельное разрешение; исследование не включает live автоматически. Постоянные параметры не меняются. Готовность данных и общий выключатель live проверяются отдельно.</InfoNote></div>
    <p role="status" className="text-sm">{!controller.available ? "Состояние адаптивного live не подтверждено." : !savedPermission ? "Адаптивный live не разрешён." : accepted === 0 ? "Адаптивный live разрешён · действующих профилей нет, ожидается инициализация." : `Адаптивный live разрешён · принято профилей: ${accepted}.`}</p>
    <div><Button type="button" variant="outline" disabled={!controller.available || controller.permissionBusy || enabled === savedPermission} onClick={() => {
      void controller.savePermission(enabled).then((ok) => { if (ok) { setDraft(null); setSaved(true); } });
    }}>Сохранить разрешение адаптивного live</Button></div>
    {saved && <p role="status" className="text-sm">Разрешение адаптивного live сохранено.</p>}
  </div>;
}

export function AdaptiveProfiles({ algorithm, controller, telegram }: {
  algorithm: Algorithm; controller: AdaptiveProfilesController; telegram?: ReturnType<typeof useTelegramRegistry> | undefined;
}) {
  const allProfiles = controller.page?.profiles ?? [];
  const profiles = allProfiles.filter((profile) => profile.kind === "adaptive");
  const manualProfiles = allProfiles.filter((profile) => profile.kind === "manual");
  const adaptive = algorithm.liveSupport?.adaptive ?? true;
  const [telegramTarget, setTelegramTarget] = useState<ProfileTelegramTarget | null>(null);
  const telegramCell = (profile: AdaptiveProfile) => effectiveTelegram(telegram?.data ?? null, algorithm.id, profile.kind, profile.id).text;
  return <div className="grid min-w-0 gap-4">
    <div className="flex items-center justify-center gap-2 text-center"><h5 className="font-semibold">Профили алгоритмов</h5><InfoNote label="О профилях алгоритма">Адаптивные профили обновляются исследованиями по порогу «Минимум сетапов в день»; профили, добавленные вручную, закреплены за выбранным исследованием и не заменяются новыми. Кандидат инициализируется независимо, без повторной проверки исторического результата. Дата профиля — изменение состояния, не дата исследования. Stop исследования и удаление порога из очереди сохраняют профили.</InfoNote></div>
    {controller.loading && <Spinner label="Проверка самостоятельных профилей" />}
    {controller.error && <Alert variant="destructive" role="alert">{controller.error}</Alert>}
    {!controller.available && controller.page && <p className="text-sm">Показан последний подтверждённый снимок профилей; актуальность не подтверждена.</p>}
    <div><IconButton label="Обновить статус адаптивных профилей" icon={RefreshCw} onClick={controller.refresh} /></div>
    {controller.page && <>
      <section className="grid gap-2"><h6 className="font-semibold">Адаптивные профили</h6>
      <div className="overflow-x-auto"><Table aria-label={`Адаптивные профили · ${algorithmDisplayName(algorithm)}`}>
        <TableHeader><TableRow>{["Минимум сетапов в день", "Принятый результат", "Принятое поколение / live", "Кандидат / инициализация live", "Среднее матрицы", "Рекомендация", "Изменение состояния профиля", "Telegram-каналы"].map((title) => <TableHead key={title}>{title}</TableHead>)}{adaptive && <TableHead>Управление профилем</TableHead>}</TableRow></TableHeader>
        <TableBody>{profiles.map((profile) => <TableRow key={profile.id}>
          <TableCell>{profile.minSetupsPerDay === 0 ? "0 · без частотного допуска" : profile.minSetupsPerDay}{!profile.inResearchQueue && <p className="text-xs text-muted-foreground">Вне исследовательской очереди</p>}</TableCell>
          <TableCell><SlotResearch slot={{ ...profile, finalizedGenerationId: profile.acceptedGenerationId, runningStudyId: null }} /></TableCell>
          <TableCell><SlotIncumbent slot={profile} available={controller.available} /></TableCell>
          <TableCell><SlotPending slot={profile} /></TableCell>
          <TableCell><SlotMatrixMean slot={profile} /></TableCell>
          <TableCell>{profile.activeGenerationId !== null && profile.selectedCell ? <>{`${profile.direction?.toUpperCase() ?? ""} · TP ${profile.selectedCell.tpPct}% / SL ${profile.selectedCell.slPct}% · ${profile.selectedCell.rawR.toFixed(2)} R`}{profile.selectedCell.forecastR !== undefined && <p className="text-xs">Выбор по прогнозу: {profile.selectedCell.forecastR.toFixed(2)} R · score матрицы {profile.selectedCell.forecastMatrixR?.toFixed(2) ?? "—"} R</p>}</> : "Нет пригодного результата"}</TableCell>
          <TableCell>{profile.updatedAt ? formatIsoDateTime(profile.updatedAt) : "—"}</TableCell>
          <TableCell>{telegramCell(profile)}</TableCell>
          {adaptive && <TableCell><div className="flex flex-wrap items-start gap-1"><ProfileControl profile={profile} controller={controller} />
            {telegram && <IconButton label={`Настройки Telegram профиля ${profile.id}`} icon={Send} disabled={telegram.busy} onClick={() => setTelegramTarget({ kind: "adaptive", id: profile.id, algorithmId: algorithm.id, title: `Адаптивный профиль ${profile.id}` })} />}
          </div></TableCell>}
        </TableRow>)}</TableBody>
      </Table></div>
      {profiles.length === 0 && <p className="text-sm text-muted-foreground">Принятых адаптивных профилей пока нет. Настройка исследования сама по себе профиль не создаёт.</p>}
      </section>
      <ManualProfiles algorithm={algorithm} controller={controller} profiles={manualProfiles} telegram={telegram} onTelegram={setTelegramTarget} />
      <p className="text-xs text-muted-foreground">Всего профилей: {controller.page.total} · квоты: всего {controller.page.limits.totalProfiles}, active/warming {controller.page.limits.runningProfiles}. Колонка Telegram показывает эффективные адресата: унаследованные от алгоритма, собственные или «Не отправляется».</p>
      {(controller.page.total > 50 || controller.offset > 0) && <div className="flex gap-2"><Button type="button" variant="outline" disabled={controller.offset === 0 || !controller.available} onClick={() => controller.setOffset(Math.max(0, controller.offset - 50))}>Предыдущие профили</Button><Button type="button" variant="outline" disabled={controller.offset + 50 >= controller.page.total || !controller.available} onClick={() => controller.setOffset(controller.offset + 50)}>Следующие профили</Button></div>}
      {controller.page.blockedHandoffs.map((handoff) => <Alert key={handoff.generationId} variant="destructive" role="alert">Результат поколения #{handoff.generationId} сохранён, профиль не допущен: {pendingErrorMessage(handoff.error)}</Alert>)}
    </>}
    {telegramTarget && telegram && <ProfileTelegramDialog key={`${telegramTarget.kind}-${telegramTarget.id}`} target={telegramTarget} state={telegram} onClose={() => setTelegramTarget(null)} />}
  </div>;
}

function ProfileStatusBadge({ profile, available }: { profile: AdaptiveProfile; available: boolean }) {
  const status = liveStatus(profile);
  const invalid = invalidReadinessCounts(profile.liveReadinessSummary);
  const problems = liveProblems(profile, available, invalid);
  return <Tooltip content={<div className="grid gap-1">
    <span className="font-medium">{status.label}</span>
    {profile.pendingStatus && <span>Кандидат: {profile.pendingStatus}</span>}
    <SlotReadiness slot={profile} invalid={invalid} />
    {profile.blockingReason && <span>{blockingReasonText(profile.blockingReason)}</span>}
    {problems.map((problem, index) => <span key={index} className="text-danger">{problem}</span>)}
  </div>}><Badge variant={status.variant}>{status.label}</Badge></Tooltip>;
}

function ManualProfiles({ algorithm, controller, profiles, telegram, onTelegram }: {
  algorithm: Algorithm; controller: AdaptiveProfilesController; profiles: AdaptiveProfile[];
  telegram?: ReturnType<typeof useTelegramRegistry> | undefined; onTelegram: (target: ProfileTelegramTarget) => void;
}) {
  const toast = useToast();
  const [deleteTarget, setDeleteTarget] = useState<AdaptiveProfile | null>(null);
  const [deleting, setDeleting] = useState(false);
  async function confirmDelete() {
    if (!deleteTarget) return;
    setDeleting(true);
    const target = deleteTarget;
    const ok = await controller.removeManual(target);
    setDeleting(false);
    setDeleteTarget(null);
    if (ok) toast.push("success", `Профиль из исследования #${target.sourceStudyId ?? target.studyId ?? "—"} будет удалён после остановки.`);
    else toast.push("error", controller.rowErrors[target.id] ?? "Не удалось удалить профиль.");
  }
  return <section className="grid gap-2">
    <div className="flex items-center gap-2"><h6 className="font-semibold">Профили, добавленные вручную</h6><InfoNote label="О ручных профилях">Профиль закрепляется за выбранным завершённым исследованием и сразу активируется. Новые исследования его не заменяют. Удаление сначала останавливает профиль, затем убирает его из списка; опубликованные сетапы сохраняются.</InfoNote></div>
    {profiles.length === 0 ? <p className="text-sm text-muted-foreground">Ручных профилей пока нет. Добавьте профиль кнопкой в строке завершённого исследования.</p> : <div className="overflow-x-auto"><Table aria-label={`Ручные профили · ${algorithmDisplayName(algorithm)}`}>
      <TableHeader><TableRow>{["ID", "Источник", "Направление / TP-SL", "Среднее МО", "Статус", "Telegram", "Действия"].map((title) => <TableHead key={title}>{title}</TableHead>)}</TableRow></TableHeader>
      <TableBody>{profiles.map((profile) => <TableRow key={profile.id}>
        <TableCell>{profile.id}</TableCell>
        <TableCell>{(profile.sourceStudyId ?? profile.studyId) === null ? "—" : `Исследование #${profile.sourceStudyId ?? profile.studyId}`}</TableCell>
        <TableCell>{profile.selectedCell ? <>{`${profile.direction?.toUpperCase() ?? ""} · TP ${profile.selectedCell.tpPct}% / SL ${profile.selectedCell.slPct}% · ${profile.selectedCell.rawR.toFixed(2)} R`}</> : "Нет пригодного результата"}</TableCell>
        <TableCell><SlotMatrixMean slot={profile} /></TableCell>
        <TableCell><ProfileStatusBadge profile={profile} available={controller.available} /></TableCell>
        <TableCell>{effectiveTelegram(telegram?.data ?? null, algorithm.id, "manual", profile.id).text}</TableCell>
        <TableCell><div className="grid gap-1">
          <div className="flex flex-wrap gap-1">
            {telegram && <IconButton label={`Настройки Telegram профиля ${profile.id}`} icon={Send} disabled={telegram.busy} onClick={() => onTelegram({ kind: "manual", id: profile.id, algorithmId: algorithm.id, title: `Ручной профиль ${profile.id}` })} />}
            <IconButton label={`Удалить профиль ${profile.id}`} icon={Trash2} disabled={!controller.available || controller.deletingManual[profile.id] === true || profile.deletePending === true || profile.deleteRequested === true} onClick={() => setDeleteTarget(profile)} />
          </div>
          {(profile.deletePending === true || profile.deleteRequested === true) && <span className="text-xs">Удаление…</span>}
          {controller.rowErrors[profile.id] && <Alert variant="destructive" role="alert">{controller.rowErrors[profile.id]}</Alert>}
        </div></TableCell>
      </TableRow>)}</TableBody>
    </Table></div>}
    <Dialog open={deleteTarget !== null} onOpenChange={(open) => { if (!open && !deleting) setDeleteTarget(null); }}>
      <DialogContent>
        <DialogHeader><DialogTitle>Удалить профиль?</DialogTitle><DialogDescription>Профиль сначала будет остановлен и дренирован, затем удалён из списка вместе с checkpoint'ами инициализации. Опубликованные сетапы и история сохранятся.</DialogDescription></DialogHeader>
        <div className="flex justify-end gap-2"><Button type="button" variant="outline" disabled={deleting} onClick={() => setDeleteTarget(null)}>Отмена</Button><Button type="button" disabled={deleting} onClick={() => { void confirmDelete(); }}>{deleting ? "Удаление…" : "Удалить"}</Button></div>
      </DialogContent>
    </Dialog>
  </section>;
}
function ProfileControl({ profile, controller }: { profile: AdaptiveProfile; controller: AdaptiveProfilesController }) {
  const action = profile.desiredRunning ? "stop" : "play";
  const blocked = profile.blockingReason !== null && action === "play";
  const label = `${action === "stop" ? "Остановить" : "Запустить"} адаптивный профиль ${profile.id}`;
  return <div className="grid gap-1" aria-busy={controller.busy[profile.id] !== undefined}>
    <IconButton label={label} icon={action === "stop" ? Square : Play} filled disabled={!controller.available || controller.busy[profile.id] !== undefined || profile.status === "stopping" || blocked} onClick={() => { void controller.command(profile, action); }} />
    {profile.desiredRunning && profile.initializationStatus === "exhausted" && <IconButton label={`Повторить запуск адаптивного профиля ${profile.id}`} icon={Play} filled disabled={!controller.available || controller.busy[profile.id] !== undefined || profile.status === "stopping" || profile.blockingReason !== null} onClick={() => { void controller.command(profile, "play"); }} />}
    {profile.status === "stopping" && <span className="text-xs">Останавливается · ожидаем drain</span>}
    {profile.initializationStatus === "exhausted" && <span className="text-xs">Попытки исчерпаны: {profile.pendingAttempts}/{profile.attemptLimit}. Play выдаст ещё 3.</span>}
    {profile.blockingReason && <span className="text-xs">{blockingReasonText(profile.blockingReason)}</span>}
    {controller.rowErrors[profile.id] && <Alert variant="destructive" role="alert">{controller.rowErrors[profile.id]}</Alert>}
  </div>;
}

function ContinuousForm({ algorithm, controller, onSaved }: { algorithm: Algorithm; controller: ContinuousController; onSaved: () => void }) {
  const { pendingConfig, config } = controller.process ?? {};
  const saved = algorithm.geometryDraft
    ? [pendingConfig, config].find(item => item?.study.algorithmVersion === algorithm.version)
    : pendingConfig ?? config;
  const baseline = saved ? { ...algorithm, params: saved.study.algorithmParams } : algorithm;
  const [scope, setScope] = useState<ScopeDraft>(() => saved ? { ...initialScope(), symbols: saved.study.instruments.map((item) => item.symbol).join("\n"), direction: restoreStudyDirection(algorithm.studyDirections, saved.study.direction),
    horizonMinutes: String(saved.study.horizonMinutes), tpLevels: saved.study.tpLevels.join(", "), slLevels: saved.study.slLevels.join(", "), minClosedPerCell: String(saved.study.minClosedPerCell), seed: String(saved.study.seed), maxTrials: String(saved.study.maxTrials), maxSeconds: String(saved.study.maxSeconds), trendMode: saved.study.trendMode ?? "mean", trendBendDays: saved.study.trendBendDays ?? "linear",
    trendBlendLambda: String(saved.study.trendBlendLambda ?? 0.7), minForecastExpectancy: String(saved.study.minForecastExpectancy ?? 0),
    forecast: restoreForecastRecipeDraft(saved.study.forecast) } : { ...initialScope(), direction: restoreStudyDirection(algorithm.studyDirections, "short") });
  const [draft, setDraft] = useState<ContinuousDraft>(() => ({ lookbackDays: String(saved?.lookbackDays ?? 30), minSetupsPerDay: (saved?.minSetupsPerDay ?? [4]).join(", "), minMeanExpectancy: String(saved?.minMeanExpectancy ?? 0.15), adaptiveEnabled: saved?.adaptiveEnabled ?? false }));
  const [algorithmDomains, setAlgorithmDomains] = useState(() => saved ? restoreDomains(algorithm.fields, saved.study.algorithmParams, saved.study.algorithmSearch) : initialDomains(algorithm.fields, algorithm.params));
  const [analyticsDomains, setAnalyticsDomains] = useState(() => saved ? restoreDomains(ANALYTICS_SEARCH_FIELDS, { ...saved.study.analyticsParams }, saved.study.analyticsSearch) : initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE }));
  const [catalog, setCatalog] = useState<CatalogInstrument[]>([]);
  const [ready, setReady] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [retry, setRetry] = useState(0);
  const locked = controller.process !== null && controller.process.status !== "stopped";
  const storedDraft = useRef<OptimizationFormDraft | null>(null);
  const initialValues = useRef({ scope, algorithmDomains, analyticsDomains });
  const draftSave = useOptimizationDraftSave(algorithm.id, algorithm.version);
  useEffect(() => {
    const request = new AbortController();
    void Promise.all([fetchPlatform<{ instruments: CatalogInstrument[] }>("/v1/instruments", request.signal), fetchPlatform<{ value: { replay?: { symbols?: string } } }>("/v1/settings/ui", request.signal), getOptimizationDraft(algorithm.id, request.signal, algorithm.version)]).then(([instruments, preferences, rawDraft]) => {
      if (request.signal.aborted) return;
      if (instruments.kind !== "ready" || preferences.kind !== "ready") { setError("Historical-каталог или сохранённый выбор недоступны. Сохранение заблокировано; повторите загрузку."); return; }
      const items = instruments.data.instruments.filter((item) => item.exchange === "bybit" && item.category === "linear");
      const initial = initialValues.current;
      const fallbackScope = initial.scope.symbols ? initial.scope : { ...initial.scope, symbols: preferences.data.value.replay?.symbols ?? items.map((item) => item.symbol).join("\n") };
      const restored = restoreOptimizationDraft(rawDraft, algorithm.fields, ANALYTICS_SEARCH_FIELDS, fallbackScope, initial.algorithmDomains, initial.analyticsDomains);
      storedDraft.current = restored;
      setCatalog(items);
      if (restored) {
        setScope(applyOptimizationDraftScope(fallbackScope, restored, "continuous", algorithm.studyDirections));
        setDraft((previous) => ({ ...previous, ...restored.continuous }));
        setAlgorithmDomains(restored.shared.algorithmDomains);
        setAnalyticsDomains(restored.shared.analyticsDomains);
      } else setScope(fallbackScope);
      setReady(true); setError(null);
    }).catch(() => {
      if (!request.signal.aborted) setError("Не удалось загрузить сохранённые настройки оптимизации. Сохранение заблокировано; повторите загрузку.");
    });
    return () => request.abort();
  }, [algorithm, locked, retry]);
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    // Radix portals retain React ancestry: never bubble this submit into the fixed-settings form.
    event.stopPropagation();
    if (!ready || controller.busy !== null || !controller.available) return;
    setError(null);
    try {
      const config = buildContinuousConfig(baseline, scope, catalog, algorithmDomains, analyticsDomains, { ...draft, adaptiveEnabled: controller.process?.config?.adaptiveEnabled ?? draft.adaptiveEnabled });
      if (await controller.save(config)) onSaved();
    } catch (cause) { setError(errorText(cause)); }
  }
  function saveDraft(): void {
    if (!ready || controller.busy !== null) return;
    const next = createOptimizationDraft(scope, algorithmDomains, analyticsDomains, storedDraft.current, {
      continuous: { lookbackDays: draft.lookbackDays, minSetupsPerDay: draft.minSetupsPerDay, minMeanExpectancy: draft.minMeanExpectancy },
    });
    storedDraft.current = next;
    draftSave.save(next);
  }
  return <form noValidate onSubmit={(event) => { void submit(event); }} onBlur={saveDraft} className="grid min-w-0 gap-5">
    {locked && <Alert>Идёт непрерывное исследование. Параметры доступны для редактирования и сохранения, но сохранённые параметры будут применены только к следующему запущенному исследованию. Текущее завершится с параметрами, заданными до его запуска.</Alert>}
    <fieldset disabled={controller.busy !== null} className="grid gap-3 sm:grid-cols-2">
      <legend className="mb-2 font-semibold">Период и отдельные пороговые профили</legend>
      <Field label="Последние N дней" hint="От 1 минуты до 3660 суток, в целых секундах; дробные сутки разрешены. Окно фиксируется сервером при старте.">{(control) => <Input {...control} type="number" min={MIN_CONTINUOUS_LOOKBACK_DAYS} max={MAX_CONTINUOUS_LOOKBACK_DAYS} step="any" value={draft.lookbackDays} onChange={(event) => setDraft({ ...draft, lookbackDays: event.target.value })} />}</Field>
      <Field label="Минимум сетапов в день — список профилей" hint="До 64 уникальных значений через запятую; 0 отключает частотный допуск. Не поисковый домен и не обещание числа live-сообщений.">{(control) => <Input {...control} maxLength={8192} value={draft.minSetupsPerDay} onChange={(event) => setDraft({ ...draft, minSetupsPerDay: event.target.value })} />}</Field>
    </fieldset>
    {!ready && !error && <Spinner label="Загрузка historical-списка" />}
    {(error ?? draftSave.saveError) && <Alert variant="destructive" role="alert">{error ?? draftSave.saveError}{!ready && <Button type="button" variant="outline" onClick={() => setRetry((value) => value + 1)}>Повторить загрузку</Button>}</Alert>}
    <OptimizationFields algorithm={baseline} scope={scope} onScopeChange={(patch) => { setScope((previous) => ({ ...previous, ...patch })); setError(null); }} catalog={catalog} ready={ready} disabled={controller.busy !== null} algorithmDomains={algorithmDomains} onAlgorithmDomainsChange={setAlgorithmDomains} analyticsDomains={analyticsDomains} onAnalyticsDomainsChange={setAnalyticsDomains} continuous
      expectationControls={<Field label="Минимальное среднее матожидание, R" hint={scope.trendMode === "forecast" || scope.trendMode === "blend" ? "Только для режима mean. Для forecast/blend действует отдельный forward-гейт: score > minForecastExpectancy, default 0. Среднее за период не ограничивает этот гейт." : "Гейт всей неокруглённой mean-матрицы: score >= minMeanExpectancy, не лучшей ячейки. По умолчанию 0.15 R."}>{(control) => <Input {...control} type="number" step="any" disabled={scope.trendMode === "forecast" || scope.trendMode === "blend"} value={draft.minMeanExpectancy} onChange={(event) => setDraft({ ...draft, minMeanExpectancy: event.target.value })} />}</Field>} />
    {controller.error && <Alert variant="destructive" role="alert">{controller.error}</Alert>}
    <div><Button type="submit" disabled={!ready || !controller.available || controller.busy !== null}>{controller.busy === "save" ? "Сохранение…" : "Сохранить параметры"}</Button></div>
  </form>;
}

export function ContinuousResearch({ controller, children }: { algorithm?: Algorithm; controller: ContinuousController; children?: ReactNode }) {
  const process = controller.process;
  const headingId = useId();
  return <section aria-labelledby={headingId} className="grid min-w-0 gap-3">
    <div className="flex items-center justify-center gap-2 text-center"><h4 id={headingId} className="font-semibold">Непрерывные исследования оптимальных параметров</h4>
      <InfoNote label="Об остановке и расчёте доходности">Pause даёт текущей цепочке завершиться и блокирует следующие исследования; Play снимает только пользовательскую паузу, не обслуживание. Stop отменяет только исследовательскую цепочку и очищает её незавершённые данные после drain. Профили и завершённая история сохраняются. Следующий Start после Stop создаёт новое исследование; техническое восстановление — отдельное действие. R рассчитан только по наблюдавшимся закрытым TP/SL-сделкам, без вымышленных нулей или SL на правом краю.</InfoNote></div>
    {controller.available && !(process?.status === "running" && process.pauseRequested === true) && <p role="status" className="flex items-center gap-2 text-sm">{process?.status === "running" && <CircleCheck aria-hidden="true" className="size-5 shrink-0 fill-success text-success-foreground" />}{process ? statuses[process.status] : "Процесс не настроен. Исследование не запущено."}</p>}
    {children}
    {controller.available && controller.admissionPaused && process?.status === "running" && <p role="status" className="text-sm">Идёт обслуживание. Новые исследования не начнутся до его завершения.</p>}
    {controller.loading && <Spinner label="Проверка непрерывного процесса" />}
    {controller.error && <Alert variant="destructive" role="alert">{controller.error}</Alert>}
    {!controller.available && process && <p className="text-sm">Показан последний подтверждённый снимок; актуальность не подтверждена.</p>}
    {process && <>
      <p className="flex flex-wrap items-center gap-2 text-sm"><span>Ревизия конфигурации: {process.configRevision}{process.activeStudyId !== null ? ` · Исследование #${process.activeStudyId}` : ""}</span>{process.phase && <Badge variant={phaseVariant(process)}>{Object.hasOwn(phases, process.phase) ? phases[process.phase] : process.phase}</Badge>}</p>
      {process.status === "error" && <Alert variant="destructive" role="alert">{process.desiredRunning === true && process.activeStudyId === null
        ? <>Непрерывное исследование остановлено после исчерпания автоматических попыток; активного исследования нет. {process.error ? <>Последняя сохранённая ошибка: {process.error.code}: {process.error.message}. </> : <>Описание последней ошибки не передано. </>}Эта запись относится к завершившейся попытке и сама по себе не означает, что источник недоступен сейчас. Для продолжения требуется явный повторный запуск.</>
        : process.error ? <>{process.error.code}: {process.error.message}. Технический сбой не означает непрохождение допуска; прежний принятый профиль может сохраняться.</>
          : <>Непрерывное исследование остановлено с ошибкой; описание ошибки не передано.</>}</Alert>}
      {process.config && <p className="text-sm">Очередь порогов: {process.config.minSetupsPerDay.join(", ")} · последние {process.config.lookbackDays} суток.{process.pendingConfig && <> Сохранено на следующее исследование: {process.pendingConfig.minSetupsPerDay.join(", ")} · последние {process.pendingConfig.lookbackDays} суток.</>}</p>}
    </>}
  </section>;
}

/** Control block in Continuous Research. Commands here affect research only. */
export function ContinuousControls({ algorithm, controller, children }: { algorithm: Algorithm; controller: ContinuousController; children?: ReactNode }) {
  const [editing, setEditing] = useState<Algorithm | null>(null);
  function editVersion(version: string) {
    setEditing(algorithm.geometryDraft?.version === version ? { ...algorithm, ...algorithm.geometryDraft } : algorithm);
  }
  const [stopOpen, setStopOpen] = useState(false);
  const [stopPending, setStopPending] = useState(false);
  const [pauseOpen, setPauseOpen] = useState(false);
  const [pausePending, setPausePending] = useState(false);
  const pauseRequest = useRef(false);
  const pauseTriggerId = useId();
  const pauseCancelId = useId();
  const controlsId = useId();
  const stopRequest = useRef(false);
  const stopTriggerId = useId();
  const stopCancelId = useId();
  const process = controller.process;
  const canStop = controller.available && controller.busy === null && !stopPending && !pausePending && process !== null && process.status !== "stopped" && process.status !== "stopping";
  const running = process?.status === "running" && process.desiredRunning !== false && process.config !== null;
  const canCommandPause = controller.available && controller.error === null && controller.busy === null && !stopPending && !pausePending && running;
  const paused = process?.pauseRequested === true;
  const requestingPause = controller.busy === "pause";
  const recoveryExhausted = process?.status === "error" && process.error?.code === "durable_resume_retry_exhausted"
    && process.config !== null && process.activeStudyId !== null;
  async function confirmStop() {
    if (!canStop || stopRequest.current) return;
    stopRequest.current = true; setStopPending(true);
    try {
      if (await controller.stop()) setStopOpen(false);
    } finally {
      stopRequest.current = false; setStopPending(false);
    }
  }
  async function confirmPause() {
    if (!canCommandPause || paused || pauseRequest.current) return;
    pauseRequest.current = true; setPausePending(true); setPauseOpen(false);
    try { if (await controller.pause()) setPauseOpen(false); }
    finally { pauseRequest.current = false; setPausePending(false); }
  }
  return <section id={controlsId} tabIndex={-1} aria-label="Управление непрерывным исследованием" className="grid min-w-0 gap-3">
    <div className="flex flex-wrap items-center justify-start gap-3">
      <IconButton label="Обновить статус непрерывного процесса" icon={RefreshCw} onClick={controller.refresh} disabled={controller.busy !== null} />
      <IconButton label="Настроить непрерывное исследование" icon={Settings} onClick={() => editVersion((process?.pendingConfig ?? process?.config)?.study.algorithmVersion ?? algorithm.version)} disabled={!controller.available || controller.busy !== null} />
      <IconButton id={pauseTriggerId} label="Приостановить непрерывное исследование" icon={Pause} filled disabled={!canCommandPause || paused} onClick={() => setPauseOpen(true)} />
      {process && process.status !== "stopped" ? <IconButton id={stopTriggerId} label={process.status === "stopping" ? "Остановка запрошена · ожидаем drain" : "Остановить непрерывное исследование"} icon={Square} filled disabled={!canStop} onClick={() => setStopOpen(true)} />
        : <IconButton id={stopTriggerId} label="Запустить непрерывное исследование" icon={Play} filled disabled={!controller.available || !process?.config || controller.busy !== null} onClick={() => { void controller.start(); }} />}
      {paused && process.status !== "stopped" && process.status !== "stopping" && <IconButton label="Возобновить непрерывное исследование" icon={Play} filled disabled={!canCommandPause} onClick={() => { void controller.start(); }} />}
      {(paused || requestingPause) && process?.status === "running" && <div role="status" className="flex items-center gap-2 text-sm text-muted-foreground">
        {(requestingPause || process.pauseState === "pausing") && controller.available && controller.error === null && <Spinner label="Ожидание завершения текущей исследовательской цепочки" />}
        <span>{requestingPause ? "Запрашиваем паузу…" : process.pauseState === "pausing" ? "Постановка на паузу" : "На паузе"}</span>
      </div>}
      {recoveryExhausted && <Button type="button" variant="outline" disabled={!controller.available || controller.busy !== null} onClick={() => { void controller.retryRecovery(); }}>Повторить восстановление исследования</Button>}
      {children}
    </div>
    {recoveryExhausted && <InfoNote label="О повторе восстановления">Повтор восстановления сохраняет тот же ID исследования, сохранённый вход и исходный абсолютный дедлайн, без нового окна. Отдельная команда recovery/retry разрешает повтор технического восстановления; возобновление допуска обслуживания его не сбрасывает. Start после Stop создаёт новое исследование.</InfoNote>}
    <Dialog open={pauseOpen} onOpenChange={(next) => { if (!pauseRequest.current) setPauseOpen(next); }}>
      <DialogContent className="max-w-2xl" onOpenAutoFocus={(event) => { event.preventDefault(); document.getElementById(pauseCancelId)?.focus(); }} onCloseAutoFocus={(event) => { event.preventDefault(); const trigger = document.getElementById(pauseTriggerId); (trigger && !trigger.matches(":disabled") ? trigger : document.getElementById(controlsId))?.focus(); }}>
        <DialogHeader><DialogTitle>Приостановить непрерывное исследование?</DialogTitle><DialogDescription>Алгоритм: {algorithmDisplayName(algorithm)}. Текущая исследовательская цепочка полностью завершится, включая replay и аналитику. Новые исследования не начнутся до возобновления. Результаты, live-профили и сбор данных сохраняются.</DialogDescription></DialogHeader>
        {controller.error && <Alert variant="destructive" role="alert">{controller.error}</Alert>}
        {(!canCommandPause || paused) && !pausePending && <p role="status" className="text-sm">Пауза сейчас недоступна: обновите статус исследования.</p>}
        <div className="flex flex-wrap justify-end gap-2" aria-busy={pausePending}>
          <Button id={pauseCancelId} type="button" variant="outline" disabled={pausePending} onClick={() => setPauseOpen(false)}>Отмена</Button>
          <Button type="button" disabled={!canCommandPause || paused} onClick={() => { void confirmPause(); }}>{pausePending ? "Запрашиваем паузу…" : "Приостановить исследование"}</Button>
        </div>
      </DialogContent>
    </Dialog>
    <Dialog open={stopOpen} onOpenChange={(next) => { if (!stopRequest.current) setStopOpen(next); }}>
      <DialogContent className="max-w-2xl" onOpenAutoFocus={(event) => { event.preventDefault(); document.getElementById(stopCancelId)?.focus(); }} onCloseAutoFocus={(event) => { event.preventDefault(); document.getElementById(stopTriggerId)?.focus(); }}>
        <DialogHeader>
          <DialogTitle>Остановить непрерывное исследование?</DialogTitle>
          <DialogDescription>Алгоритм: {algorithmDisplayName(algorithm)}. Остановится только исследовательская цепочка; её незавершённые данные будут очищены после drain. Профили, завершённая история и постоянный live сохраняются.</DialogDescription>
        </DialogHeader>
        {controller.error && <Alert variant="destructive" role="alert">{controller.error}</Alert>}
        {!canStop && !stopPending && <p role="status" className="text-sm">Остановка сейчас недоступна: обновите статус и проверьте состояние исследования.</p>}
        <div className="flex shrink-0 flex-wrap justify-end gap-2" aria-busy={stopPending}>
          <Button id={stopCancelId} type="button" variant="outline" disabled={stopPending} onClick={() => setStopOpen(false)}>Отмена</Button>
          <Button type="button" disabled={!canStop} onClick={() => { void confirmStop(); }}>{stopPending ? "Запрашиваем остановку…" : "Остановить исследование"}</Button>
        </div>
      </DialogContent>
    </Dialog>
    <Dialog open={editing !== null} onOpenChange={next => { if (!next) setEditing(null); }}>
      <DialogContent className="max-w-4xl">
        <DialogHeader><div className="flex items-center gap-2"><DialogTitle>Непрерывное исследование · {algorithmDisplayName(algorithm)}</DialogTitle><InfoNote>Сохранение не запускает исследование и не включает live. Сервер фиксирует последние N суток при фактическом старте, без lag; вся цепочка использует один период и снимок. Включённая кластеризация выбирает только первый сетап.</InfoNote></div><DialogDescription>Метаданные и домены как в ручной оптимизации. Даты и зрелость первого сетапа фиксирует сервер.</DialogDescription></DialogHeader>
        {editing && algorithm.geometryDraft && <Field label="Версия треугольников" hint="У каждой версии свой черновик. Версия исследования изменится только после сохранения параметров.">
          {control => <Select {...control} value={editing.version} disabled={controller.busy !== null} onChange={event => editVersion(event.target.value)}>
            <option value="1">v1</option><option value="2">v2 · Геометрия</option>
          </Select>}
        </Field>}
        <div className="grid min-w-0 gap-4">{editing && <ContinuousForm key={editing.version} algorithm={editing} controller={controller} onSaved={() => setEditing(null)} />}</div>
      </DialogContent>
    </Dialog>
  </section>;
}
