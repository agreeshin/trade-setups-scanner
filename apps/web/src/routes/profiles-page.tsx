import { useEffect, useMemo, useState } from "react";
import { Alert } from "../components/ui/alert";
import { Badge, type BadgeVariant } from "../components/ui/badge";
import { PageHeader } from "../components/ui/page-header";
import { Pagination } from "../components/ui/pagination";
import { Select } from "../components/ui/select";
import { Spinner } from "../components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { Tooltip } from "../components/ui/tooltip";
import { fetchPlatform, type PlatformState } from "../lib/platform-api";
import { fixedSummaryStatus, listProfileSummary, profilePageSize, type ProfileSummary } from "../lib/profiles-api";
import { errorText } from "./platform-controls";
import { effectiveTelegram, useTelegramRegistry } from "./telegram-channels";
import { blockingReasonText, pendingErrorMessage } from "./continuous-study";
import { useRouteActive } from "./route-active";

export function ProfilesPage() {
  const routeActive = useRouteActive();
  const [state, setState] = useState<PlatformState<{ profiles: ProfileSummary[]; total: number }>>({ kind: "loading" });
  const [offset, setOffset] = useState(0);
  const [filter, setFilter] = useState<"all" | "active">("all");
  const telegram = useTelegramRegistry(true);
  const [algorithms, setAlgorithms] = useState<PlatformState<{ algorithms: { id: string; name: string; externalName?: string }[] }>>({ kind: "loading" });
  useEffect(() => {
    if (!routeActive) return;
    const request = new AbortController();
    void fetchPlatform<{ algorithms: { id: string; name: string; externalName?: string }[] }>("/v1/algorithms?scope=manual", request.signal).then((result) => { if (!request.signal.aborted) setAlgorithms(result); });
    return () => request.abort();
  }, [routeActive]);
  useEffect(() => {
    if (!routeActive) return;
    let disposed = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let request: AbortController | undefined;
    async function load() {
      if (disposed || document.visibilityState === "hidden") return;
      const current = new AbortController();
      request = current;
      try {
        const next = await listProfileSummary(current.signal, offset, filter === "active");
        if (disposed || current.signal.aborted) return;
        if (offset > 0 && offset >= next.total) {
          setOffset(Math.max(0, Math.ceil(next.total / profilePageSize) - 1) * profilePageSize);
          return;
        }
        setState({ kind: "ready", data: next });
        const active = next.profiles.some((profile) => profile.kind === "fixed" ? profile.enabled : profile.desiredRunning);
        timer = setTimeout(() => { void load(); }, active ? 3000 : 15000);
      } catch (cause) {
        if (disposed || current.signal.aborted) return;
        setState({ kind: "unreachable", detail: errorText(cause) });
        timer = setTimeout(() => { void load(); }, 15000);
      }
    }
    const visibility = () => { request?.abort(); clearTimeout(timer); if (document.visibilityState !== "hidden") void load(); };
    void load();
    document.addEventListener("visibilitychange", visibility);
    return () => { disposed = true; request?.abort(); clearTimeout(timer); document.removeEventListener("visibilitychange", visibility); };
  }, [routeActive, offset, filter]);
  const names = useMemo(() => new Map(algorithms.kind === "ready" ? algorithms.data.algorithms.map((algorithm) => [algorithm.id, algorithm.externalName ?? algorithm.name] as const) : []), [algorithms]);
  const profiles = state.kind === "ready" ? state.data.profiles : [];
  function changePage(next: number) {
    setState({ kind: "loading" });
    setOffset(next);
  }
  return <section aria-labelledby="profiles-heading" className="grid gap-4">
    <PageHeader id="profiles-heading" title="Профили" description="Сводная картина всех профилей, которые выпускают сетапы и передают их в Telegram. Колонка Telegram показывает эффективные адресата: унаследованные от алгоритма, собственные или «Не отправляется». Страница только отображает статусы; управление остаётся на странице «Алгоритмы»." />
    <div className="flex flex-wrap items-center justify-between gap-2">
      <Select aria-label="Фильтр профилей" value={filter} onChange={(event) => { changePage(0); setFilter(event.target.value === "active" ? "active" : "all"); }}>
        <option value="all">Все профили</option>
        <option value="active">Активные</option>
      </Select>
      <p className="text-sm text-muted-foreground">Обновление: 3 с при активной работе, 15 с в покое.</p>
    </div>
    {state.kind === "loading" && <Spinner label="Загрузка профилей" />}
    {state.kind === "unreachable" && <Alert variant="destructive" role="alert">Профили недоступны ({state.detail})</Alert>}
    {state.kind === "ready" && <>
      {profiles.length === 0 ? <p className="text-sm text-muted-foreground">Профилей по выбранному фильтру нет.</p> : <div className="overflow-x-auto"><Table aria-label="Сводные профили">
        <TableHeader><TableRow>{["Алгоритм", "Тип", "Источник", "Направление / TP-SL", "Статус", "Telegram"].map((title) => <TableHead key={title}>{title}</TableHead>)}</TableRow></TableHeader>
        <TableBody>{profiles.map((profile) => {
          const status = summaryStatus(profile);
          return <TableRow key={profile.id}>
            <TableCell>{names.get(profile.algorithmId) ?? profile.algorithmId}</TableCell>
            <TableCell><Badge variant={profile.kind === "fixed" ? "info" : profile.kind === "manual" ? "warning" : "success"}>{profile.kind === "fixed" ? "Постоянные параметры" : profile.kind === "manual" ? "Ручной" : "Адаптивный"}</Badge></TableCell>
            <TableCell>{profileSource(profile)}</TableCell>
            <TableCell>{profile.kind === "fixed" ? `${profile.fixedAnalytics?.direction.toUpperCase() ?? "—"} · TP ${profile.fixedAnalytics?.tpPct ?? "—"}% / SL ${profile.fixedAnalytics?.slPct ?? "—"}%` : profile.selectedCell ? `${profile.direction?.toUpperCase() ?? ""} · TP ${profile.selectedCell.tpPct}% / SL ${profile.selectedCell.slPct}%${profile.selectedCell.rawR != null ? ` · ${profile.selectedCell.rawR.toFixed(2)} R` : ""}` : "—"}</TableCell>
            <TableCell><Tooltip content={<div className="grid gap-1"><span className="font-medium">{status.label}</span>{status.detail}</div>}><Badge variant={status.variant}>{status.label}</Badge></Tooltip></TableCell>
            <TableCell>{effectiveTelegram(telegram.data, profile.algorithmId, profile.kind, profile.profileId).text}</TableCell>
          </TableRow>;
        })}</TableBody>
      </Table></div>}
      <Pagination label="Страницы профилей" page={offset / profilePageSize + 1} pages={Math.ceil(state.data.total / profilePageSize)}
        summary={`Профили: ${profiles.length ? offset + 1 : 0}–${offset + profiles.length} из ${state.data.total}`}
        onPrev={() => changePage(offset - profilePageSize)} onNext={() => changePage(offset + profilePageSize)} onPage={(next) => changePage((next - 1) * profilePageSize)} />
    </>}
  </section>;
}

function profileSource(profile: ProfileSummary) {
  if (profile.kind === "fixed") return `${profile.label ?? "Профиль"} · v${profile.algorithmVersion ?? "1"}`;
  const source = profile.source?.studyId != null ? `Исследование #${profile.source.studyId}` : `Поколение #${profile.source?.generationId ?? "—"}`;
  if (profile.pendingGenerationId == null || profile.activeGenerationId == null || profile.pendingGenerationId === profile.activeGenerationId) return source;
  const pending = profile.pendingStudyId != null ? `исследование #${profile.pendingStudyId}` : `поколение #${profile.pendingGenerationId}`;
  return <div className="grid gap-1">
    <span>{profile.activeStatus === "active" ? "Выдаёт: " : ""}{source}</span>
    <span className="text-muted-foreground">{profile.pendingStatus === "warming" ? "Прогревается" : "Замена"}: {pending}</span>
  </div>;
}

function summaryStatus(profile: ProfileSummary): { label: string; variant: BadgeVariant; detail: React.ReactNode } {
  if (profile.kind === "fixed") {
    const status = fixedSummaryStatus(profile.status);
    if (!profile.enabled) return { label: "Остановлен", variant: "neutral", detail: <span>Профиль выключен.</span> };
    if (!status) return { label: "Ожидание", variant: "warning", detail: <span>Статус ещё не получен.</span> };
    const report = status.detail as { waitingReason?: unknown; lastError?: unknown } | null;
    const detail = <div className="grid gap-1">
      <span>Готовы {status.ready ?? 0} из {status.total ?? 0}; ожидают {status.waiting ?? 0}; ошибок {status.errors ?? 0}.{status.lastScanAt ? ` Последний проход: ${new Date(status.lastScanAt).toLocaleString()}.` : ""}</span>
      {typeof report?.waitingReason === "string" && report.waitingReason !== "live_disabled" && <span>Причина ожидания: {report.waitingReason.slice(0, 120)}</span>}
      {report?.lastError != null && <span>Последняя ошибка: {pendingErrorMessage(report.lastError)}</span>}
    </div>;
    if (status.state === "error") return { label: "Ошибка", variant: "danger", detail };
    if (status.state === "waiting") {
      const disabled = report?.waitingReason === "live_disabled";
      return { label: disabled ? "Live выключен" : "Ожидание", variant: "warning", detail };
    }
    if (status.state === "warming") return { label: `Прогрев ${status.ready ?? 0}/${status.total ?? 0}`, variant: "warning", detail };
    if (!status.ready) return { label: "Ожидание", variant: "warning", detail };
    if ((status.ready ?? 0) < (status.total ?? 0) || status.state === "partial") return { label: `Активны ${status.ready ?? 0} из ${status.total ?? 0}`, variant: "warning", detail };
    if (status.state === "ready") return { label: "Активно", variant: "success", detail };
    return { label: "Ожидание", variant: "warning", detail };
  }
  const summary = profile.liveReadinessSummary;
  const failed = profile.pendingStatus === "error" || profile.status === "error" || profile.activeStatus === "error";
  const detail = <div className="grid gap-1">
    {profile.blockingReason && <span>{blockingReasonText(profile.blockingReason)}</span>}
    {profile.pendingError != null && <span>{profile.pendingStatus === "waiting_resource" ? "Ожидание" : "Последняя ошибка"}: {pendingErrorMessage(profile.pendingError)}</span>}
    {summary && <span>Готовы {summary.readyInstruments} из {summary.totalInstruments}; ожидают {summary.waitingInstruments}.</span>}
    {summary?.waitingReasons?.map((entry, index) => <span key={index}>{entry.reason}: {entry.count}</span>)}
    {profile.meanExpectancy != null && <span>Среднее МО: {profile.meanExpectancy.toFixed(2)} R</span>}
    {profile.updatedAt && <span>Обновлено: {new Date(profile.updatedAt).toLocaleString()}</span>}
  </div>;
  if (profile.status === "stopping") return { label: "Остановка", variant: "warning", detail };
  if (!profile.desiredRunning) return { label: "Остановлен", variant: "neutral", detail };
  if (profile.blockingReason) return { label: profile.blockingReason === "global_live_disabled" ? "Live выключен" : "Нет допуска", variant: "warning", detail };
  if (profile.activeStatus === "active") {
    const partial = summary && summary.readyInstruments < summary.totalInstruments;
    const label = partial ? `Активны ${summary.readyInstruments} из ${summary.totalInstruments}` : "Активно";
    if (failed) return { label: `${label} · Ошибка замены`, variant: "warning", detail };
    if (partial) return { label, variant: "warning", detail };
    return { label: "Активно", variant: "success", detail };
  }
  if (failed) return { label: "Ошибка", variant: "danger", detail };
  if (profile.pendingStatus === "warming") return { label: "Прогрев", variant: "warning", detail };
  return { label: "Ожидание", variant: "warning", detail };
}
