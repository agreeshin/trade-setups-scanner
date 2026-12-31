import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";
import { Play, Plus, Settings, Square, Trash2 } from "lucide-react";
import { Alert } from "../components/ui/alert";
import { Badge, type BadgeVariant } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Checkbox } from "../components/ui/checkbox";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { IconButton } from "../components/ui/icon-button";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { Spinner } from "../components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { Tooltip } from "../components/ui/tooltip";
import { useToast } from "../components/ui/toast";
import { ParameterInput, TriangleFlag } from "../components/algorithm-parameter-input";
import { algorithmParameterDisplayLabel, getParameter, groupIndicatorParameters, parameterText, parseParameter, setParameter, type AlgorithmParams } from "../lib/algorithm-parameters";
import { groupTriangleParameters, triangleSide } from "../lib/triangle-parameter-groups";
import {
  createFixedProfile, deleteFixedProfile, listFixedProfiles, setFixedProfileEnabled, updateFixedProfile,
  type FixedAnalytics, type FixedProfile, type FixedProfileBody,
} from "../lib/profiles-api";
import { algorithmDisplayName, errorText, parseFixedAnalytics, type Algorithm } from "./platform-controls";

const groups = [
  { title: "Цена и объём", keys: ["priceGrowthPct", "priceDropPct", "windowMinutes", "volumeMultiplier"] },
  { title: "Базовый объём", keys: ["baselineLongDays", "baselineShortDays"] },
  { title: "Качество данных и повторные сигналы", keys: ["cooldownMinutes", "maxGapPercent", "maxConsecutiveGapMinutes", "requiredRecentMinutes"] },
];

type AnalyticsDraft = { direction: "long" | "short"; tpPct: string; slPct: string; timeShiftMinutes: string; priceChangePct: string | null };

function defaultAnalytics(algorithm: Algorithm, saved: FixedAnalytics | null | undefined): AnalyticsDraft {
  const direction = algorithm.studyDirections.length === 1 ? algorithm.studyDirections[0] : saved?.direction ?? algorithm.studyDirections[0];
  return {
    direction,
    tpPct: saved?.tpPct == null ? "" : String(saved.tpPct),
    slPct: saved?.slPct == null ? "" : String(saved.slPct),
    timeShiftMinutes: String(saved?.timeShiftMinutes ?? 0),
    priceChangePct: saved?.priceChangePct == null ? null : String(saved.priceChangePct),
  };
}

function versionFields(algorithm: Algorithm, version: string) {
  return version === "2" ? algorithm.geometryDraft?.fields ?? algorithm.fields : algorithm.fields;
}

function versionDefaults(algorithm: Algorithm, version: string): AlgorithmParams {
  return version === "2" ? algorithm.geometryDraft?.params ?? algorithm.params : algorithm.fixedParams ?? algorithm.params;
}

function profileParams(profile: FixedProfile | null | undefined, algorithm: Algorithm, version: string): Record<string, string> {
  const initial = profile?.params ?? versionDefaults(algorithm, version);
  return Object.fromEntries(versionFields(algorithm, version).map((field) => [field.key, parameterText(getParameter(initial, field))]));
}

export function FixedProfiles({ algorithm, selected, onSaved }: { algorithm: Algorithm; selected: boolean; onSaved: () => void }) {
  const toast = useToast();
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
    if (!selected) return;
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
        if (!disposed && !current.signal.aborted) setError(errorText(cause));
      } finally {
        if (!disposed && !current.signal.aborted) setLoading(false);
      }
    }
    const visibility = () => { request?.abort(); clearTimeout(timer); if (document.visibilityState !== "hidden") void load(); };
    void load();
    document.addEventListener("visibilitychange", visibility);
    return () => { disposed = true; request?.abort(); clearTimeout(timer); document.removeEventListener("visibilitychange", visibility); };
  }, [algorithm.id, selected, refreshRevision]);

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

  const triangles = triangleSide(algorithm.id) !== undefined || algorithm.id === "triangles" || algorithm.fields.some((field) => field.key === "signalMode" && field.options?.includes("retest"));
  return <section className="grid min-w-0 gap-4">
    <div className="flex items-center justify-between gap-2">
      <div className="flex items-center gap-2 text-center"><h4 className="font-semibold">Live-сканирование с постоянными параметрами</h4></div>
      <Button type="button" disabled={busyId !== null} onClick={() => setDialog({ open: true })}><Plus />Добавить профиль</Button>
    </div>
    {loading && <Spinner label="Загрузка профилей постоянного live" />}
    {error && <Alert variant="destructive" role="alert">{error}</Alert>}
    {!loading && !error && profiles.length === 0 && <p className="text-sm text-muted-foreground">Профилей постоянного live пока нет. Добавьте первый профиль.</p>}
    {profiles.length > 0 && <div className="overflow-x-auto"><Table aria-label={`Профили постоянного live · ${algorithmDisplayName(algorithm)}`}>
      <TableHeader><TableRow>{["Профиль", "Параметры", "Аналитика", "Статус", "Управление профилем"].map((title) => <TableHead key={title}>{title}</TableHead>)}</TableRow></TableHeader>
      <TableBody>{profiles.map((profile) => {
        const status = fixedStatus(profile);
        return <TableRow key={profile.id}>
          <TableCell><div className="grid gap-1"><span className="font-medium">{profile.label ?? `Профиль ${profile.id}`}</span><span className="text-xs text-muted-foreground">v{profile.algorithmVersion}</span></div></TableCell>
          <TableCell><span className="text-xs">{profileSummary(algorithm, profile)}</span></TableCell>
          <TableCell>{profile.fixedAnalytics ? `${profile.fixedAnalytics.direction.toUpperCase()} · TP ${profile.fixedAnalytics.tpPct ?? "—"}% / SL ${profile.fixedAnalytics.slPct ?? "—"}%` : "Без плана"}</TableCell>
          <TableCell><Tooltip content={<div className="grid gap-1"><span className="font-medium">{status.label}</span>{status.detail}</div>}><Badge variant={status.variant}>{status.label}</Badge></Tooltip></TableCell>
          <TableCell><div className="flex flex-wrap items-center gap-1">
            <IconButton label={profile.enabled ? `Остановить профиль ${profile.id}` : `Запустить профиль ${profile.id}`} icon={profile.enabled ? Square : Play} filled disabled={busyId !== null || profile.deleteRequested === true} onClick={() => { void toggle(profile); }} />
            <IconButton label={`Настройки профиля ${profile.id}`} icon={Settings} disabled={busyId !== null} onClick={() => setDialog({ open: true, profile })} />
            <IconButton label={`Создать копию профиля ${profile.id}`} icon={Plus} disabled={busyId !== null} onClick={() => setDialog({ open: true, copy: profile })} />
            <IconButton label={`Удалить профиль ${profile.id}`} icon={Trash2} disabled={busyId !== null || profile.deleteRequested === true} onClick={() => setDeleteTarget(profile)} />
            {profile.deleteRequested && <span className="text-xs">Удаление…</span>}
          </div></TableCell>
        </TableRow>;
      })}</TableBody>
    </Table></div>}
    <p className="text-xs text-muted-foreground">Профили постоянного live используют общие Telegram-настройки алгоритма. Статус показывает готовность инструментов после прогрева; при наведении — подробности.</p>
    <FixedProfileDialog algorithm={algorithm} state={dialog} onClose={() => setDialog({ open: false })} onSaved={() => { onSaved(); refresh(); }} onBusy={setBusyId} />
    <Dialog open={deleteTarget !== null} onOpenChange={(open) => { if (!open && !deleting) setDeleteTarget(null); }}>
      <DialogContent>
        <DialogHeader><DialogTitle>Удалить профиль?</DialogTitle><DialogDescription>Профиль сначала будет остановлен, затем удалён вместе с checkpoint'ами. Опубликованные сетапы и история сохранятся.</DialogDescription></DialogHeader>
        <div className="flex justify-end gap-2"><Button type="button" variant="outline" disabled={deleting} onClick={() => setDeleteTarget(null)}>Отмена</Button><Button type="button" variant="destructive" disabled={deleting} onClick={() => { void confirmDelete(); }}>{deleting ? "Удаление…" : "Удалить"}</Button></div>
      </DialogContent>
    </Dialog>
  </section>;
}

function profileSummary(algorithm: Algorithm, profile: FixedProfile): string {
  const fields = versionFields(algorithm, profile.algorithmVersion);
  return fields.slice(0, 4).map((field) => `${algorithmParameterDisplayLabel(field)}: ${parameterText(getParameter(profile.params, field))}`).join(" · ");
}

function fixedStatus(profile: FixedProfile): { label: string; variant: BadgeVariant; detail: ReactNode } {
  if (!profile.enabled) return { label: "Остановлен", variant: "neutral", detail: <span>Профиль выключен.</span> };
  const status = profile.status;
  if (!status) return { label: "Ожидание", variant: "warning", detail: <span>Статус ещё не получен от исполнителя.</span> };
  const base = <span>Готовы {status.ready} из {status.total}; ожидают {status.waiting}; ошибок {status.errors}.{status.lastScanAt ? ` Последний проход: ${new Date(status.lastScanAt).toLocaleString()}.` : ""}</span>;
  if (status.state === "error") return { label: "Ошибка", variant: "danger", detail: base };
  if (status.state === "warming") return { label: `Прогрев ${status.ready}/${status.total}`, variant: "warning", detail: base };
  if (status.ready < status.total || status.state === "partial") return { label: `Активны ${status.ready} из ${status.total}`, variant: "warning", detail: base };
  if (status.state === "ready") return { label: "Активно", variant: "success", detail: base };
  return { label: "Ожидание", variant: "warning", detail: base };
}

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
  useEffect(() => {
    if (!state.open) return;
    const nextVersion = source?.algorithmVersion ?? algorithm.fixedVersion ?? algorithm.version;
    setVersion(nextVersion);
    setParams(profileParams(source, algorithm, nextVersion));
    setLabel(source?.label ?? "");
    setAnalytics(defaultAnalytics(algorithm, source?.fixedAnalytics ?? algorithm.fixedAnalytics));
    setError(null);
  }, [state.open, source, algorithm]);
  const fields = versionFields(algorithm, version);
  const triangles = triangleSide(algorithm.id) !== undefined || algorithm.id === "triangles" || algorithm.fields.some((field) => field.key === "signalMode" && field.options?.includes("retest"));
  const side = triangleSide(algorithm.id);
  const indicatorParameters = triangles ? groupTriangleParameters(fields, side) : groupIndicatorParameters(fields);
  const general = triangles ? [] : groups;
  const ungrouped = indicatorParameters.ungrouped.filter((field) => !general.some((group) => group.keys.includes(field.key)));
  const fieldGroups = [...general, ...(ungrouped.length ? [{ title: "Другие параметры", keys: ungrouped.map((field) => field.key) }] : [])];
  const byKey = new Map(fields.map((field) => [field.key, field]));
  function editVersion(next: string) {
    setVersion(next);
    setParams(profileParams(source && source.algorithmVersion === next ? source : null, algorithm, next));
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
        <Field label="Название профиля" hint="Необязательно; по умолчанию «Профиль N».">{control => <Input {...control} maxLength={120} value={label} onChange={(event) => setLabel(event.target.value)} />}</Field>
        <Field label="Версия алгоритма" hint="Для треугольников доступны V1 и V2.">{control => <Select {...control} value={version} disabled={busy} onChange={(event) => editVersion(event.target.value)}>
          <option value="1">V1</option>
          {algorithm.geometryDraft && <option value="2">V2 · Геометрия</option>}
        </Select>}</Field>
        {fieldGroups.map((group) => <fieldset key={group.title} className="grid gap-3 sm:grid-cols-2">
          <legend className="px-1 text-sm font-semibold">{group.title}</legend>
          {group.keys.map((key) => {
            const field = byKey.get(key);
            if (!field) return null;
            const label = algorithmParameterDisplayLabel(field);
            return <Field key={key} label={label}>{control => triangles && field.type === "boolean"
              ? <TriangleFlag field={field} label={label} value={params[key] ?? ""} onChange={(value) => setParams((current) => ({ ...current, [key]: value }))} />
              : <ParameterInput {...control} field={field} label={label} numeric value={params[key] ?? ""} onChange={(value) => setParams((current) => ({ ...current, [key]: value }))} />}</Field>;
          })}
        </fieldset>)}
        <fieldset className="grid gap-3 sm:grid-cols-2">
          <legend className="px-1 text-sm font-semibold">Аналитика постоянного live</legend>
          {algorithm.studyDirections.length === 1 ? <p className="text-sm">Направление: <strong>{analytics.direction.toUpperCase()}</strong></p> : <Field label="Направление сделки">{control => <Select {...control} value={analytics.direction} onChange={(event) => {
            const direction = algorithm.studyDirections.find((side) => side === event.target.value);
            if (direction) editAnalytics({ direction });
          }}>{algorithm.studyDirections.map((side) => <option key={side} value={side}>{side.toUpperCase()}</option>)}</Select>}</Field>}
          <Field label="Сдвиг входа, мин" hint="От 0 до 43 200 минут после сигнала.">{control => <Input {...control} type="number" step="any" value={analytics.timeShiftMinutes} onChange={(event) => editAnalytics({ timeShiftMinutes: event.target.value })} />}</Field>
          {(["tpPct", "slPct"] as const).map(key => <Field key={key} label={key === "tpPct" ? "TP, %" : "SL, %"} hint="Больше 0 и не более 100%.">{control => <Input {...control} type="number" step="any" value={analytics[key]} onChange={(event) => editAnalytics({ [key]: event.target.value })} />}</Field>)}
          <label className="flex items-center gap-2 text-sm"><Checkbox disabled={busy} checked={analytics.priceChangePct !== null} onCheckedChange={(checked) => editAnalytics({ priceChangePct: checked === true ? "0" : null })} />Учитывать смещение цены</label>
          {analytics.priceChangePct !== null && <Field label="Смещение цены, %" hint="От −100 до 1000%.">{control => <Input {...control} type="number" step="any" value={analytics.priceChangePct} onChange={(event) => editAnalytics({ priceChangePct: event.target.value })} />}</Field>}
        </fieldset>
        {error && <Alert variant="destructive" role="alert">{error}</Alert>}
        <div className="flex justify-end gap-2"><Button type="button" variant="outline" disabled={busy} onClick={onClose}>Отмена</Button><Button type="submit" disabled={busy}>{busy ? "Сохранение…" : "Сохранить"}</Button></div>
      </form>
    </DialogContent>
  </Dialog>;
}
