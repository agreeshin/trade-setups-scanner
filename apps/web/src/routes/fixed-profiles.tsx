import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";
import { Play, Plus, Send, Settings, Square, Trash2 } from "lucide-react";
import { Alert } from "../components/ui/alert";
import { Badge, type BadgeVariant } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { IconButton } from "../components/ui/icon-button";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { Spinner } from "../components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { Tooltip } from "../components/ui/tooltip";
import { useToast } from "../components/ui/toast";
import { algorithmParameterDisplayLabel, getParameter, parameterText, parseParameter, setParameter } from "../lib/algorithm-parameters";
import {
  createFixedProfile, deleteFixedProfile, listFixedProfiles, setFixedProfileEnabled, updateFixedProfile,
  type FixedProfile, type FixedProfileBody,
} from "../lib/profiles-api";
import { algorithmDisplayName, errorText, parseFixedAnalytics, type Algorithm } from "./platform-controls";
import { AlgorithmParamFields, AnalyticsFields, defaultAnalytics, paramsDraft, versionDefaults, versionFields, type AnalyticsDraft } from "./algorithm-settings-fields";
import { TriangleLatency, type DirectionalLiveStatus } from "./triangle-latency";
import { useRouteActive } from "./route-active";
import { effectiveTelegram, ProfileTelegramDialog, useTelegramRegistry, type ProfileTelegramTarget } from "./telegram-channels";

function profileParams(profile: FixedProfile | null | undefined, algorithm: Algorithm, version: string): Record<string, string> {
  return paramsDraft(profile?.params ?? versionDefaults(algorithm, version), versionFields(algorithm, version));
}

export function FixedProfiles({ algorithm, selected, onSaved, telegram }: {
  algorithm: Algorithm; selected: boolean; onSaved: () => void; telegram?: ReturnType<typeof useTelegramRegistry> | undefined;
}) {
  const toast = useToast();
  const routeActive = useRouteActive();
  const [telegramTarget, setTelegramTarget] = useState<ProfileTelegramTarget | null>(null);
  const [profiles, setProfiles] = useState<FixedProfile[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [refreshRevision, setRefreshRevision] = useState(0);
  const [dialog, setDialog] = useState<{ open: boolean; profile?: FixedProfile; copy?: FixedProfile }>({ open: false });
  const [deleteTarget, setDeleteTarget] = useState<FixedProfile | null>(null);
  const [deleting, setDeleting] = useState(false);
  const [busyId, setBusyId] = useState<number | "new" | null>(null);
  const refresh = useCallback(() => setRefreshRevision((value) => value + 1), []);

  useEffect(() => {
    if (!routeActive || !selected) return;
    let disposed = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let request: AbortController | undefined;
    async function load() {
      if (disposed || document.visibilityState === "hidden") return;
      const current = new AbortController();
      request = current;
      try {
        const next = await listFixedProfiles(algorithm.id, current.signal);
        if (disposed || current.signal.aborted) return;
        setProfiles(next.profiles);
        setError(null);
        timer = setTimeout(() => { void load(); }, next.profiles.some((profile) => profile.enabled || profile.deleteRequested) ? 3000 : 15000);
      } catch (cause) {
        if (disposed || current.signal.aborted) return;
        setError(errorText(cause));
        timer = setTimeout(() => { void load(); }, 15000);
      } finally {
        if (!disposed && !current.signal.aborted) setLoading(false);
      }
    }
    const visibility = () => { request?.abort(); clearTimeout(timer); if (document.visibilityState !== "hidden") void load(); };
    void load();
    document.addEventListener("visibilitychange", visibility);
    return () => { disposed = true; request?.abort(); clearTimeout(timer); document.removeEventListener("visibilitychange", visibility); };
  }, [algorithm.id, selected, routeActive, refreshRevision]);

  async function toggle(profile: FixedProfile) {
    if (busyId !== null) return;
    const current = new AbortController();
    setBusyId(profile.id);
    try {
      await setFixedProfileEnabled(profile.id, !profile.enabled, current.signal);
      toast.push("success", profile.enabled ? `Профиль «${profile.label ?? profile.id}» остановлен.` : `Профиль «${profile.label ?? profile.id}» запущен.`);
      onSaved();
      refresh();
    } catch (cause) {
      toast.push("error", errorText(cause));
    } finally {
      setBusyId(null);
    }
  }

  async function confirmDelete() {
    if (!deleteTarget) return;
    setDeleting(true);
    try {
      const result = await deleteFixedProfile(deleteTarget.id, new AbortController().signal);
      toast.push("success", result.status === "stopping" ? "Профиль будет удалён после остановки." : "Профиль удалён.");
      setDeleteTarget(null);
      onSaved();
      refresh();
    } catch (cause) {
      toast.push("error", errorText(cause));
    } finally {
      setDeleting(false);
    }
  }

  return <section className="grid min-w-0 gap-4">
    <div className="flex items-center justify-between gap-2">
      <div className="flex items-center gap-2 text-center"><h4 className="font-semibold">Live-сканирование с постоянными параметрами</h4></div>
      <Button type="button" disabled={busyId !== null} onClick={() => setDialog({ open: true })}><Plus />Добавить профиль</Button>
    </div>
    {loading && <Spinner label="Загрузка профилей постоянного live" />}
    {error && <Alert variant="destructive" role="alert">{error}</Alert>}
    {!loading && !error && profiles.length === 0 && <p className="text-sm text-muted-foreground">Профилей постоянного live пока нет. Добавьте первый профиль.</p>}
    {profiles.length > 0 && <div className="overflow-x-auto"><Table aria-label={`Профили постоянного live · ${algorithmDisplayName(algorithm)}`}>
      <TableHeader><TableRow>{["Профиль", "Параметры", "Аналитика", "Статус", "Telegram", "Управление профилем"].map((title) => <TableHead key={title}>{title}</TableHead>)}</TableRow></TableHeader>
      <TableBody>{profiles.map((profile) => {
        const status = fixedStatus(profile);
        return <TableRow key={profile.id}>
          <TableCell><div className="grid gap-1"><span className="font-medium">{profile.label ?? `Профиль ${profile.id}`}</span><span className="text-xs text-muted-foreground">v{profile.algorithmVersion}</span></div></TableCell>
          <TableCell><span className="text-xs">{profileSummary(algorithm, profile)}</span></TableCell>
          <TableCell>{profile.fixedAnalytics ? `${profile.fixedAnalytics.direction.toUpperCase()} · TP ${profile.fixedAnalytics.tpPct ?? "—"}% / SL ${profile.fixedAnalytics.slPct ?? "—"}%` : "Без плана"}</TableCell>
          <TableCell><Tooltip content={<div className="grid gap-1"><span className="font-medium">{status.label}</span>{status.detail}</div>}><Badge variant={status.variant}>{status.label}</Badge></Tooltip></TableCell>
          <TableCell>{effectiveTelegram(telegram?.data ?? null, algorithm.id, "fixed", profile.id).text}</TableCell>
          <TableCell><div className="flex flex-wrap items-center gap-1">
            <IconButton label={profile.enabled ? `Остановить профиль ${profile.id}` : `Запустить профиль ${profile.id}`} icon={profile.enabled ? Square : Play} filled disabled={busyId !== null || profile.deleteRequested === true} onClick={() => { void toggle(profile); }} />
            <IconButton label={`Настройки профиля ${profile.id}`} icon={Settings} disabled={busyId !== null} onClick={() => setDialog({ open: true, profile })} />
            {telegram && <IconButton label={`Настройки Telegram профиля ${profile.id}`} icon={Send} disabled={telegram.busy} onClick={() => setTelegramTarget({ kind: "fixed", id: profile.id, algorithmId: algorithm.id, title: profile.label ?? `Профиль ${profile.id}` })} />}
            <IconButton label={`Создать копию профиля ${profile.id}`} icon={Plus} disabled={busyId !== null} onClick={() => setDialog({ open: true, copy: profile })} />
            <IconButton label={`Удалить профиль ${profile.id}`} icon={Trash2} disabled={busyId !== null || profile.deleteRequested === true} onClick={() => setDeleteTarget(profile)} />
            {profile.deleteRequested && <span className="text-xs">Удаление…</span>}
          </div></TableCell>
        </TableRow>;
      })}</TableBody>
    </Table></div>}
    <p className="text-xs text-muted-foreground">Профили постоянного live по умолчанию используют Telegram-настройки алгоритма; кнопка Telegram в строке задаёт собственные каналы и параметры или отключает отправку. Статус показывает готовность инструментов после прогрева; при наведении — подробности.</p>
    {telegramTarget && telegram && <ProfileTelegramDialog key={`fixed-${telegramTarget.id}`} target={telegramTarget} state={telegram} onClose={() => setTelegramTarget(null)} />}
    {dialog.open && <FixedProfileDialog key={dialog.profile?.id ?? dialog.copy?.id ?? "new"} algorithm={algorithm} state={dialog} onClose={() => setDialog({ open: false })} onSaved={() => { onSaved(); refresh(); }} onBusy={setBusyId} />}
    <Dialog open={deleteTarget !== null} onOpenChange={(open) => { if (!open && !deleting) setDeleteTarget(null); }}>
      <DialogContent>
        <DialogHeader><DialogTitle>Удалить профиль?</DialogTitle><DialogDescription>Профиль сначала будет остановлен, затем удалён вместе с checkpoint'ами. Опубликованные сетапы и история сохранятся.</DialogDescription></DialogHeader>
        <div className="flex justify-end gap-2"><Button type="button" variant="outline" disabled={deleting} onClick={() => setDeleteTarget(null)}>Отмена</Button><Button type="button" disabled={deleting} onClick={() => { void confirmDelete(); }}>{deleting ? "Удаление…" : "Удалить"}</Button></div>
      </DialogContent>
    </Dialog>
  </section>;
}

function profileSummary(algorithm: Algorithm, profile: FixedProfile): string {
  const fields = versionFields(algorithm, profile.algorithmVersion);
  return fields.slice(0, 4).map((field) => `${algorithmParameterDisplayLabel(field)}: ${parameterText(getParameter(profile.params, field))}`).join(" · ");
}

/** The engine's full pass report; only known public fields are rendered. */
function directionalDetail(detail: unknown): DirectionalLiveStatus | null {
  if (detail === null || typeof detail !== "object") return null;
  const value = detail as Partial<DirectionalLiveStatus>;
  if (typeof value.state !== "string") return null;
  return value as DirectionalLiveStatus;
}

function fixedStatus(profile: FixedProfile): { label: string; variant: BadgeVariant; detail: ReactNode } {
  if (!profile.enabled) return { label: "Остановлен", variant: "neutral", detail: <span>Профиль выключен.</span> };
  const status = profile.status;
  if (!status) return { label: "Ожидание", variant: "warning", detail: <span>Статус ещё не получен от исполнителя.</span> };
  const report = directionalDetail(status.detail);
  const waitingByTimeframe = Object.entries(report?.waitingFrames ?? {}).filter(([, count]) => (count ?? 0) > 0);
  const base = <div className="grid gap-1">
    <span>Готовы {status.ready} из {status.total}; ожидают {status.waiting}; ошибок {status.errors}.{status.lastScanAt ? ` Последний проход: ${new Date(status.lastScanAt).toLocaleString()}.` : ""}</span>
    {report?.waitingReason && <span>Причина ожидания: {reasonLabel(report.waitingReason)}.</span>}
    {waitingByTimeframe.length > 0 && <span>Ожидают по таймфреймам: {waitingByTimeframe.map(([timeframe, count]) => `${timeframe} — ${count}`).join(", ")}</span>}
    {report?.deferred != null && report.deferred > 0 && <span>Отложено инструментов: {report.deferred}.</span>}
    {report?.pendingInstruments != null && report.pendingInstruments > 0 && <span>Восстанавливается из истории: {report.pendingInstruments}.</span>}
    {report?.evaluationErrors != null && report.evaluationErrors > 0 && <span>Ошибок расчёта: {report.evaluationErrors}.</span>}
    {report && <TriangleLatency status={report} />}
  </div>;
  if (status.state === "error") return { label: "Ошибка", variant: "danger", detail: base };
  if (status.state === "waiting") return { label: report?.waitingReason === "live_disabled" ? "Live выключен" : "Ожидание", variant: "warning", detail: base };
  if (status.state === "warming") return { label: `Прогрев ${status.ready}/${status.total}`, variant: "warning", detail: base };
  // Warmup finished, but some instruments still wait for data: show the share instead of claiming full readiness.
  if (status.ready < status.total || status.state === "partial") return { label: `Активны ${status.ready} из ${status.total}`, variant: "warning", detail: base };
  if (status.state === "ready") return { label: "Активно", variant: "success", detail: base };
  return { label: "Ожидание", variant: "warning", detail: base };
}

const reasonLabels: Record<string, string> = {
  live_disabled: "Live выключен", warming: "Прогрев истории", instrument_error: "Ошибка обработки инструмента", scan_failed: "Ошибка сканирования",
  waiting_tail: "Ожидание свежих закрытых минут", insufficient_history: "Недостаточно истории", history_missing: "Отсутствует история",
  waiting_frames: "Ожидание прогрева окон", resource_wait: "Ожидание ресурсов сервера", no_instruments: "Нет инструментов",
};
const reasonLabel = (reason: string) => reasonLabels[reason] ?? reason;

function FixedProfileDialog({ algorithm, state, onClose, onSaved, onBusy }: {
  algorithm: Algorithm; state: { open: boolean; profile?: FixedProfile; copy?: FixedProfile }; onClose: () => void; onSaved: () => void; onBusy: (busy: number | "new" | null) => void;
}) {
  const toast = useToast();
  const source = state.profile ?? state.copy ?? null;
  const [version, setVersion] = useState(source?.algorithmVersion ?? algorithm.fixedVersion ?? algorithm.version);
  const [params, setParams] = useState<Record<string, string>>(() => profileParams(source, algorithm, source?.algorithmVersion ?? algorithm.fixedVersion ?? algorithm.version));
  const [label, setLabel] = useState(source?.label ?? "");
  const [analytics, setAnalytics] = useState<AnalyticsDraft>(() => defaultAnalytics(algorithm, source?.fixedAnalytics ?? algorithm.fixedAnalytics));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // The dialog is mounted per opening (keyed by its source), so the initial
  // state above is the reset; no synchronous setState in an effect is needed.
  const fields = versionFields(algorithm, version);
  function editVersion(next: string) {
    setVersion(next);
    setParams(profileParams(source?.algorithmVersion === next ? source : null, algorithm, next));
  }
  function editAnalytics(patch: Partial<AnalyticsDraft>) { setAnalytics((current) => ({ ...current, ...patch })); setError(null); }
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    event.stopPropagation();
    setError(null);
    let values = versionDefaults(algorithm, version);
    try {
      for (const field of fields) values = setParameter(values, field, parseParameter(field, params[field.key] ?? ""));
      const fixedAnalytics = parseFixedAnalytics(analytics);
      const body: FixedProfileBody = { algorithmId: algorithm.id, label: label.trim() || null, algorithmVersion: version, params: values, fixedAnalytics };
      setBusy(true);
      onBusy(state.profile ? state.profile.id : "new");
      if (state.profile) await updateFixedProfile(state.profile.id, body, new AbortController().signal);
      else await createFixedProfile(body, new AbortController().signal);
      toast.push("success", state.profile ? "Профиль обновлён и перезапущен." : "Профиль добавлен.");
      onSaved();
      onClose();
    } catch (cause) {
      setError(errorText(cause));
      toast.push("error", errorText(cause));
    } finally {
      setBusy(false);
      onBusy(null);
    }
  }
  return <Dialog open={state.open} onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
    <DialogContent className="max-w-3xl">
      <DialogHeader><DialogTitle>{state.profile ? "Настройки профиля постоянного live" : state.copy ? "Создать копию профиля" : "Добавить профиль постоянного live"}</DialogTitle><DialogDescription>Параметры алгоритма, версия и аналитика. Профиль перезапускается после сохранения. Копия не создаётся, если профиль с такими же параметрами уже существует.</DialogDescription></DialogHeader>
      <form onSubmit={(event) => { void submit(event); }} className="grid max-h-[70dvh] gap-4 overflow-y-auto pr-1">
        <Field label="Название профиля" hint="Необязательно; по умолчанию «Профиль N».">{control => <Input {...control} maxLength={120} value={label ?? ""} onChange={(event) => setLabel(event.target.value)} />}</Field>
        <Field label="Версия алгоритма" hint="Для треугольников доступны V1 и V2.">{control => <Select {...control} value={version} disabled={busy} onChange={(event) => editVersion(event.target.value)}>
          <option value="1">V1</option>
          {algorithm.geometryDraft && <option value="2">V2 · Геометрия</option>}
        </Select>}</Field>
        <AlgorithmParamFields algorithm={algorithm} fields={fields} params={params} onChange={(key, value) => setParams((current) => ({ ...current, [key]: value }))} />
        <AnalyticsFields algorithm={algorithm} analytics={analytics} disabled={busy} onChange={editAnalytics} />
        {error && <Alert variant="destructive" role="alert">{error}</Alert>}
        <div className="flex justify-end gap-2"><Button type="button" variant="outline" disabled={busy} onClick={onClose}>Отмена</Button><Button type="submit" disabled={busy}>{busy ? "Сохранение…" : "Сохранить"}</Button></div>
      </form>
    </DialogContent>
  </Dialog>;
}
