import { useEffect, useRef, useState, type FormEvent } from "react";
import { apiFetch } from "../lib/platform-api";
import { randomRequestId } from "../lib/utils";
import { canRetryFailedHistoryPlan, clearPendingHistoryCommand, readPendingHistoryCommand, savePendingHistoryCommand,
  type BackfillPipeline, type BackfillPlanItemsPage, type BackfillPlanRow, type PendingHistoryCommand } from "../lib/history-api";
import { Alert } from "../components/ui/alert";
import { Badge } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Card } from "../components/ui/card";
import { Checkbox } from "../components/ui/checkbox";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { PageHeader, SectionHeader } from "../components/ui/page-header";
import { PageSidebar, PageSidebarPanel } from "../components/ui/page-sidebar";
import { Select } from "../components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { InstrumentPicker, type CatalogInstrument } from "./instrument-picker";
import { endOfRangeDateChange, errorText, localTime, localTimezoneLabel, replayRange, utcMidnightOnDateChange, writePlatform } from "./platform-controls";
import { usePlatformPoll } from "./use-platform-poll";
import { CollectionLiveOverview, HistoryAggregates } from "./history-aggregates";
import { RouteActiveContext, useRouteActive } from "./route-active";

interface Coverage { instrumentId: number; firstMinuteUnix: number | null; lastMinuteUnix: number | null; totalCandles: number; intervals: { startUnix: number; endUnix: number }[]; gaps: { startUnix: number; endUnix: number }[] }
interface BackfillJob { id: string | number; instrumentId: number; fromUnix: number; toUnix: number; status: string; checkpointUnix: number | null; error: string | null }
interface CollectionTarget { instrumentId: number; enabled: boolean; lastCollectedUnix: number | null }
interface JobCounts { queued: number; running: number; done: number; cancel_requested: number; cancelled: number; failed: number }

const PHASE_LABELS = { waiting_raw: "ждёт raw", pending: "ожидает", throttled: "ограничено ресурсами", queued: "в очереди", running: "выполняется", cancel_requested: "отмена запрошена", done: "готово", failed: "ошибка", cancelled: "отменено" };
const PIPELINE_LABELS = { pending: "Ожидает обработки", running: "Обрабатывается", done: "Обработка завершена", failed: "Ошибка обработки", cancelled: "Обработка отменена" };
function PhaseCounts({ phase, counts }: { phase: "1m" | "HTF"; counts: BackfillPipeline["raw"] | BackfillPipeline["htf"] }) {
  return <p className="text-xs">{phase}: {Object.entries(counts).map(([status, count]) => `${PHASE_LABELS[status as keyof typeof PHASE_LABELS]} ${count}`).join("; ")}.</p>;
}
function PipelineProgress({ pipeline }: { pipeline: BackfillPlanRow["pipeline"] }) {
  if (!pipeline) return <p className="text-xs text-muted-foreground">Прогресс raw/HTF неизвестен: прежний план без pipeline.</p>;
  return <div className="grid gap-1">
    <Badge variant={pipeline.status === "failed" ? "danger" : pipeline.status === "done" ? "success" : pipeline.status === "running" ? "info" : "neutral"}>{PIPELINE_LABELS[pipeline.status]}</Badge>
    <p className="text-xs">Обработано {pipeline.completedInstruments} из {pipeline.totalInstruments} инструментов; периодов: {pipeline.timeframes.length}.</p>
    <PhaseCounts phase="1m" counts={pipeline.raw} /><PhaseCounts phase="HTF" counts={pipeline.htf} />
    <p className="text-xs text-muted-foreground">Обработка не подтверждает полноту свечей.</p>
  </div>;
}
function HistoryPlanActivity({ plans }: { plans: BackfillPlanRow[] }) {
  const pipelines = plans.flatMap((plan) => plan.pipeline ? [plan.pipeline] : []);
  // Fixed-size counters only; all values come from durable plan-item projections.
  const totals: Pick<BackfillPipeline, "totalInstruments" | "completedInstruments" | "raw" | "htf"> = {
    totalInstruments: 0, completedInstruments: 0,
    raw: { pending: 0, throttled: 0, queued: 0, running: 0, cancel_requested: 0, done: 0, failed: 0, cancelled: 0 },
    htf: { waiting_raw: 0, pending: 0, throttled: 0, queued: 0, running: 0, done: 0, failed: 0, cancelled: 0 },
  };
  for (const item of pipelines) {
    totals.totalInstruments += item.totalInstruments; totals.completedInstruments += item.completedInstruments;
    for (const key of Object.keys(totals.raw) as (keyof typeof totals.raw)[]) totals.raw[key] += item.raw[key];
    for (const key of Object.keys(totals.htf) as (keyof typeof totals.htf)[]) totals.htf[key] += item.htf[key];
  }
  return <section aria-label="Прогресс планов истории" className="grid gap-1 rounded-md border border-input p-3">
    <p className="text-sm font-medium">Сохраняемый прогресс raw → HTF по всем элементам планов</p>
    {pipelines.length > 0 && <>
      <p className="text-sm" role="status">Обработано {totals.completedInstruments} из {totals.totalInstruments} инструментов в {pipelines.length} планах. В работе: {pipelines.filter((item) => item.status === "running" || item.status === "pending").length}; с ошибкой: {pipelines.filter((item) => item.status === "failed").length}; завершено: {pipelines.filter((item) => item.status === "done").length}; отменено: {pipelines.filter((item) => item.status === "cancelled").length}.</p>
      <PhaseCounts phase="1m" counts={totals.raw} /><PhaseCounts phase="HTF" counts={totals.htf} />
      <p className="text-xs text-muted-foreground">Счётчики отражают элементы планов, не уникальный каталог или полноту свечей. Постановка raw-заданий и подготовка HTF — разные стадии.</p>
    </>}
    {plans.length > pipelines.length && <p className="text-sm text-muted-foreground">Прогресс raw/HTF неизвестен для {plans.length - pipelines.length} прежних планов без pipeline.</p>}
    {plans.length === 0 && <p className="text-sm text-muted-foreground">Планов истории пока нет.</p>}
  </section>;
}

function PlanItemsPage({ planId, after, revision, instruments, onPage }: { planId: number; after: number; revision: number; instruments: CatalogInstrument[]; onPage: (id: number) => void }) {
  const state = usePlatformPoll<BackfillPlanItemsPage>(`/v1/history/backfill-plans/${planId}/items?limit=100${after ? `&afterInstrumentId=${after}` : ""}`, revision);
  if (state.kind === "loading") return <p role="status">Чтение инструментов плана…</p>;
  if (state.kind === "unreachable") return <Alert variant="destructive" role="alert">Инструменты плана неизвестны ({state.detail}). Это не означает, что инструментов нет.</Alert>;
  return <>
    <div className="overflow-x-auto"><Table><TableHeader><TableRow><TableHead>Инструмент / постановка</TableHead><TableHead>Raw 1m</TableHead><TableHead>HTF</TableHead><TableHead>Checkpoint HTF</TableHead></TableRow></TableHeader>
      <TableBody>{state.data.items.map((item) => <TableRow key={item.instrumentId}>
        <TableCell>{instruments.find((instrument) => instrument.id === item.instrumentId)?.symbol ?? `ID ${item.instrumentId}`}<p className="text-xs">Постановка: {item.dispatchStatus}</p></TableCell>
        <TableCell>{PHASE_LABELS[item.rawStatus]}<p className="text-xs">Задание raw: {item.rawJobId ?? "нет"}</p>{item.rawError && <p role="alert" className="max-w-sm break-words text-xs text-danger">{item.rawError}</p>}</TableCell>
        <TableCell>{PHASE_LABELS[item.htfStatus]}<p className="max-w-xs break-words text-xs">Задание HTF: {item.aggregationJobId ?? "нет"}</p>{item.htfError && <p role="alert" className="max-w-sm break-words text-xs text-danger">{item.htfError}</p>}</TableCell>
        <TableCell>{item.aggregationCursorUnix === null ? "ещё нет" : localTime(item.aggregationCursorUnix)}<p className="text-xs text-muted-foreground">Не сертификат полноты.</p></TableCell>
      </TableRow>)}</TableBody></Table></div>
    {state.data.items.length === 0 && <p>В этой странице инструментов нет.</p>}
    <div className="flex flex-wrap gap-2">{after > 0 && <Button variant="outline" onClick={() => onPage(0)}>Сначала</Button>}{state.data.nextAfterInstrumentId !== null && <Button variant="outline" onClick={() => onPage(state.data.nextAfterInstrumentId!)}>Следующие инструменты</Button>}</div>
  </>;
}
function PlanItems({ planId, revision, instruments, active }: { planId: number; revision: number; instruments: CatalogInstrument[]; active: boolean }) {
  const [after, setAfter] = useState(0);
  const parentActive = useRouteActive();
  return <RouteActiveContext.Provider value={active && parentActive}><section aria-label={`Инструменты плана ${planId}`} className="grid gap-3">
    <SectionHeader title={`Инструменты плана #${planId}`} />
    <p className="text-sm text-muted-foreground">До 100 инструментов на странице. Следующая страница заменяет предыдущую; сводка выше учитывает весь план.</p>
    <PlanItemsPage key={after} planId={planId} after={after} revision={revision} instruments={instruments} onPage={setAfter} />
  </section></RouteActiveContext.Provider>;
}

const HISTORY_TABS = [
  { id: "upload", label: "Загрузка истории" },
  { id: "collection", label: "Текущий сбор свечей" },
  { id: "jobs", label: "Задания загрузки" },
  { id: "aggregates", label: "Старшие свечи" },
] as const;
type HistoryTab = (typeof HISTORY_TABS)[number]["id"];

function InstrumentCoverage({ id, revision }: { id: number; revision: number }) {
  const state = usePlatformPoll<Coverage>(`/v1/history/instruments/${id}/coverage`, revision, 0);
  if (state.kind === "loading") return <p className="text-sm text-muted-foreground">Загрузка покрытия…</p>;
  if (state.kind === "unreachable") return <Alert variant="destructive" role="alert">Покрытие неизвестно: API недоступен ({state.detail}). Это не означает отсутствие данных.</Alert>;
  return <section className="grid gap-3" aria-labelledby="coverage-heading"><SectionHeader id="coverage-heading" title="Покрытие истории" />
    <p>Свечей: {state.data.totalCandles}. Первая минута: {state.data.firstMinuteUnix === null ? "нет" : localTime(state.data.firstMinuteUnix)}. Последняя минута: {state.data.lastMinuteUnix === null ? "нет" : localTime(state.data.lastMinuteUnix)}.</p>
    {state.data.totalCandles === 0 && <p>В БД нет свечей этого инструмента.</p>}
    <div className="grid gap-3 sm:grid-cols-2">{[{ label: "Непрерывные интервалы", rows: state.data.intervals }, { label: "Пропуски", rows: state.data.gaps }].map((group) => <Card key={group.label} className="gap-2 p-4"><h3 className="font-medium">{group.label}: {group.rows.length}</h3><ul className="max-h-64 overflow-y-auto text-sm">{group.rows.slice(0, 100).map((interval, index) => <li key={index}>{localTime(interval.startUnix)} – {localTime(interval.endUnix)}</li>)}</ul>{group.rows.length > 100 && <p className="text-sm text-muted-foreground">Показаны первые 100.</p>}</Card>)}</div>
  </section>;
}

interface CoverageSummaryRow { instrumentId: number; exchange: string; category: string; symbol: string; status: string; firstMinuteUnix: number | null; lastMinuteUnix: number | null; totalCandles: number | null; missingMinutes: number | null; verifiedMinutes: number | null; summaryStatus?: "fresh" | "stale" | "building" | "unavailable"; summaryUpdatedAt?: string | null }
interface GapRepairRow { id: number; instrumentId: number; symbol: string; status: "queued" | "running" | "done" | "failed"; gapsProcessed: number; filledMinutes: number; verifiedMinutes: number; error: string | null; createdAt: string; updatedAt: string }

function CoverageOverview({ revision }: { revision: number }) {
  const state = usePlatformPoll<{ instruments: CoverageSummaryRow[] }>("/v1/history/instruments/coverage-summary", revision, 0);
  const [filter, setFilter] = useState("");
  const [withDataOnly, setWithDataOnly] = useState(true);
  if (state.kind === "loading") return <p className="text-sm text-muted-foreground">Загрузка обзора покрытия…</p>;
  if (state.kind === "unreachable") return <Alert variant="destructive" role="alert">Обзор покрытия неизвестен: API недоступен ({state.detail}). Это не означает отсутствие данных.</Alert>;
  const all = state.data.instruments;
  const withData = all.filter((row) => row.totalCandles !== null && row.totalCandles > 0).length;
  const unknown = all.filter((row) => row.totalCandles === null).length;
  const needle = filter.trim().toLowerCase();
  const rows = all.filter((row) => (!withDataOnly || row.totalCandles === null || row.totalCandles > 0 || (row.summaryStatus !== undefined && row.summaryStatus !== "fresh")) && row.symbol.toLowerCase().includes(needle));
  return <section aria-labelledby="coverage-overview-heading" className="grid gap-3">
    <SectionHeader id="coverage-overview-heading" title="Обзор покрытия истории" description="«Пропущено минут» — суммарные разрывы между первой и последней сохранённой минутой инструмента; точные интервалы — в детальном покрытии ниже." />
    <span className="text-xs text-muted-foreground">Инструментов со свечами: {withData} из {all.length}.</span>
    {unknown > 0 && <p role="status" className="text-sm text-muted-foreground">Покрытие ещё неизвестно для {unknown} инструментов: сводка строится или недоступна. Это не означает отсутствие данных.</p>}
    <div className="flex flex-wrap items-end gap-4">
      <Field label="Фильтр по символу" className="min-w-48">{(control) => <Input value={filter} onChange={(event) => setFilter(event.target.value)} {...control} />}</Field>
      <label className="flex items-center gap-2 pb-1 text-sm"><Checkbox checked={withDataOnly} onCheckedChange={(checked) => setWithDataOnly(checked === true)} /> Только инструменты со свечами</label>
    </div>
    <div className="max-h-96 overflow-auto rounded-md border border-input"><Table>
      <TableHeader className="sticky top-0 bg-background"><TableRow><TableHead>Инструмент</TableHead><TableHead>Статус</TableHead><TableHead>Первая минута</TableHead><TableHead>Последняя минута</TableHead><TableHead numeric>Свечей</TableHead><TableHead numeric>Пропущено минут</TableHead><TableHead numeric>Из них без торговли</TableHead></TableRow></TableHeader>
      <TableBody>{rows.slice(0, 200).map((row) => <TableRow key={row.instrumentId}>
        <TableCell className="font-medium">{row.symbol}</TableCell>
        <TableCell>{row.status}{row.summaryStatus && <span className="block text-xs text-muted-foreground" title={row.summaryUpdatedAt ?? undefined}>{({ fresh: "Сводка актуальна", stale: "Сводка устарела — последние подтверждённые данные", building: "Сводка строится", unavailable: "Сводка недоступна" })[row.summaryStatus]}</span>}</TableCell>
        <TableCell>{row.firstMinuteUnix === null ? row.totalCandles === null ? "неизвестно" : "нет" : localTime(row.firstMinuteUnix)}</TableCell>
        <TableCell>{row.lastMinuteUnix === null ? row.totalCandles === null ? "неизвестно" : "нет" : localTime(row.lastMinuteUnix)}</TableCell>
        <TableCell numeric>{row.totalCandles ?? "неизвестно"}</TableCell>
        <TableCell numeric>{row.totalCandles === 0 ? "—" : row.missingMinutes ?? "неизвестно"}</TableCell>
        <TableCell numeric>{row.totalCandles === 0 ? "—" : row.verifiedMinutes ?? "неизвестно"}</TableCell>
      </TableRow>)}</TableBody>
    </Table></div>
    {rows.length > 200 && <p className="text-sm text-muted-foreground">Показаны первые 200 из {rows.length}.</p>}
    {rows.length === 0 && <p>Нет инструментов по текущему фильтру.</p>}
  </section>;
}

export function HistoryPage() {
  const [revision, setRevision] = useState(0);
  const [tab, setTab] = useState<HistoryTab>("upload");
  const catalog = usePlatformPoll<{ instruments: CatalogInstrument[] }>("/v1/instruments", revision, 0);
  const jobs = usePlatformPoll<{ jobs: BackfillJob[]; counts: JobCounts }>("/v1/history/backfill-jobs", revision);
  const targets = usePlatformPoll<{ targets: CollectionTarget[] }>("/v1/history/collection-targets", revision);
  const plans = usePlatformPoll<{ plans: BackfillPlanRow[] }>("/v1/history/backfill-plans", revision);
  const repairs = usePlatformPoll<{ jobs: GapRepairRow[] }>("/v1/history/gap-repairs", revision);
  const [instrumentId, setInstrumentId] = useState("");
  const [collectionSymbols, setCollectionSymbols] = useState("");
  const [symbols, setSymbols] = useState("");
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [detailPlanId, setDetailPlanId] = useState<number | null>(null);
  const retryInFlight = useRef<number | null>(null);
  const retryRequest = useRef<AbortController | null>(null);
  const [retryBusyPlan, setRetryBusyPlan] = useState<number | null>(null);
  const [retryError, setRetryError] = useState<{ planId: number; detail: string } | null>(null);
  // At most one compact acknowledged DTO, released/replaced on the next retry
  // or unmount. Show the actual returned child even before a stale list catches up.
  const [acceptedRetry, setAcceptedRetry] = useState<BackfillPlanRow | null>(null);
  useEffect(() => () => { retryRequest.current?.abort(); }, []);
  const [pendingHistory, setPendingHistory] = useState<{ command: PendingHistoryCommand | null; error: string | null }>(() => {
    try { return { command: readPendingHistoryCommand(), error: null }; }
    catch (cause) { return { command: null, error: errorText(cause) }; }
  });
  const instruments = catalog.kind === "ready" ? catalog.data.instruments : [];
  const listedPlans = plans.kind === "ready" ? plans.data.plans : [];
  const displayedPlans = (acceptedRetry && !listedPlans.some((plan) => plan.id === acceptedRetry.id)
    ? [acceptedRetry, ...listedPlans].sort((a, b) => b.id - a.id) : listedPlans)
    .map((plan) => acceptedRetry?.retryOfPlanId === plan.id
      ? { ...plan, retryPlanId: acceptedRetry.id, retryEligible: false } : plan);
  const unconfirmedRetryError = retryError && !displayedPlans.some((plan) => plan.id === retryError.planId && plan.retryPlanId != null)
    ? retryError : null;
  const selected = instruments.find((instrument) => String(instrument.id) === instrumentId);
  const target = targets.kind === "ready" ? targets.data.targets.find((item) => item.instrumentId === selected?.id) : undefined;
  const pickedInstruments = [...new Set(symbols.split(/[\s,;]+/).filter(Boolean))]
    .map((symbol) => instruments.find((instrument) => instrument.symbol === symbol))
    .filter((instrument): instrument is CatalogInstrument => instrument !== undefined);
  const counts = jobs.kind === "ready" && jobs.data.counts ? jobs.data.counts : null;
  const activeJobs = counts === null ? 0 : counts.queued + counts.running + counts.cancel_requested;
  const activePlans = plans.kind === "ready" ? plans.data.plans.filter((plan) => plan.status === "active") : [];
  const pendingPlanItems = activePlans.reduce((sum, plan) => sum + plan.counts.pending, 0);
  const instrumentName = (id: number) => instruments.find((instrument) => instrument.id === id)?.symbol ?? `ID ${id}`;

  const collectionSelection = collectionSymbols.split(/[\s,;]+/).filter(Boolean);
  const collectionSelectionIds = instruments.filter((instrument) => collectionSelection.includes(instrument.symbol)).map((instrument) => instrument.id);

  async function importListingToCollection() {
    setBusy(true); setError(null);
    try {
      const response = await apiFetch("/v1/history/instruments/listing");
      const payload = await response.json() as { instruments?: { id: number; symbol: string }[]; error?: string };
      if (!response.ok || !payload.instruments) throw new Error(payload.error ?? `HTTP ${response.status}`);
      const merged = new Set(collectionSelection);
      for (const instrument of payload.instruments) merged.add(instrument.symbol);
      setCollectionSymbols([...merged].join("\n"));
      setRevision((value) => value + 1);
      setMessage(`Листинг Bybit загружен: ${payload.instruments.length} инструментов. Выбрано: ${merged.size}.`);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }

  async function bulkSetCollection(enabled: boolean) {
    setBusy(true); setError(null); setMessage(null);
    try {
      if (collectionSelectionIds.length === 0) throw new Error("Выберите хотя бы один инструмент.");
      let updated = 0;
      for (let index = 0; index < collectionSelectionIds.length; index += 1000) {
        const chunk = collectionSelectionIds.slice(index, index + 1000);
        const response = await apiFetch("/v1/history/collection-targets", {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ instrumentIds: chunk, enabled }),
        });
        const payload = await response.json() as { updated?: number; error?: string };
        if (!response.ok) throw new Error(payload.error ?? `HTTP ${response.status}`);
        updated += payload.updated ?? 0;
      }
      setRevision((value) => value + 1);
      setMessage(enabled
        ? `Сбор включён для ${updated} инструментов. Инструменты с историей сначала дозаполнят хвост от последней свечи до текущей закрытой минуты (задания видны во вкладке «Задания загрузки»), затем перейдут к поминутному сбору. Инструменты без сохранённой истории ждут явной догрузки.`
        : `Сбор выключен для ${updated} инструментов.`);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }

  async function startGapRepairs() {
    setBusy(true); setError(null); setMessage(null);
    try {
      if (collectionSelectionIds.length === 0) throw new Error("Выберите хотя бы один инструмент.");
      let created = 0;
      for (let index = 0; index < collectionSelectionIds.length; index += 1000) {
        const chunk = collectionSelectionIds.slice(index, index + 1000);
        const response = await apiFetch("/v1/history/gap-repairs", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ instrumentIds: chunk }),
        });
        const payload = await response.json() as { created?: number; error?: string };
        if (!response.ok) throw new Error(payload.error ?? `HTTP ${response.status}`);
        created += payload.created ?? 0;
      }
      setRevision((value) => value + 1);
      setMessage(`Создано операций ремонта пропусков: ${created}. Заполняются только реальные пропуски между сохранёнными свечами; минуты без торговли подтверждаются маркерами.`);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }

  async function importListing() {
    setBusy(true); setError(null); setMessage(null);
    try {
      const response = await apiFetch("/v1/history/instruments/listing");
      const payload = await response.json() as { instruments?: CatalogInstrument[]; error?: string };
      if (!response.ok) throw new Error(payload.error ?? `HTTP ${response.status}`);
      const listing = payload.instruments ?? [];
      const merged = new Set([...pickedInstruments.map((instrument) => instrument.symbol), ...listing.map((instrument) => instrument.symbol)]);
      setSymbols([...merged].sort().join("\n"));
      setRevision((value) => value + 1);
      setMessage(`Импортирован текущий листинг Bybit: ${listing.length} линейных бессрочных USDT-контрактов. Список можно отредактировать перед подтверждением загрузки.`);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }

  async function mutation(path: string, body: unknown, method: string, success: string) {
    setBusy(true); setError(null); setMessage(null);
    try { await writePlatform(path, body, method); setMessage(success); setRevision((value) => value + 1); }
    catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }

  async function sendHistory(command: PendingHistoryCommand) {
    setError(null); setMessage(null); setBusy(true);
    try {
      savePendingHistoryCommand(command);
      setPendingHistory({ command, error: null });
      const response = await apiFetch("/v1/history/backfill-plans", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(command),
      });
      const payload = await response.json() as { plan?: BackfillPlanRow; error?: string };
      if (!response.ok || !payload.plan || !Number.isSafeInteger(payload.plan.id) || payload.plan.id < 1) throw new Error(payload.error ?? `HTTP ${response.status}: подтверждение плана некорректно`);
      const plan = payload.plan;
      clearPendingHistoryCommand(command.idempotencyKey);
      setPendingHistory({ command: readPendingHistoryCommand(), error: null });
      setRevision((value) => value + 1);
      setMessage(`Создан план загрузки #${plan.id}: ${plan.counts.total} инструментов. Сервер распределяет инструменты плана по мере освобождения лимитов — сейчас назначено ${plan.counts.enqueued}, ожидает ${plan.counts.pending}${plan.counts.failed > 0 ? `, с невыполнимым объёмом: ${plan.counts.failed}` : ""}. Назначенные инструменты включают уже сохранённые диапазоны без отдельного raw-задания; это не количество raw-заданий или завершённых HTF.`);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }
  async function retryFailedHistory(plan: BackfillPlanRow) {
    if (retryInFlight.current !== null) return;
    retryInFlight.current = plan.id; setRetryBusyPlan(plan.id); setRetryError(null); setMessage(null);
    const controller = new AbortController(); retryRequest.current = controller;
    try {
      const response = await apiFetch(`/v1/history/backfill-plans/${plan.id}/retry-failed`, {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({}), signal: controller.signal,
      });
      const payload = await response.json() as { plan?: BackfillPlanRow; created?: boolean; error?: string };
      if (!response.ok || !payload.plan || !Number.isSafeInteger(payload.plan.id) || payload.plan.id < 1
        || payload.plan.retryOfPlanId !== plan.id || typeof payload.created !== "boolean") {
        throw new Error(payload.error ?? `HTTP ${response.status}: подтверждение повтора некорректно`);
      }
      setAcceptedRetry(payload.plan); setDetailPlanId(payload.plan.id); setRevision((value) => value + 1);
      setMessage(`${payload.created ? "Создан" : "Найден ранее принятый"} повтор #${payload.plan.id} ошибок плана #${plan.id}: ${payload.plan.counts.total} инструментов. Исходные ошибки сохранены; готовый raw повторно не загружается.`);
    } catch (cause) { setRetryError({ planId: plan.id, detail: errorText(cause) }); }
    finally { retryRequest.current = null; retryInFlight.current = null; setRetryBusyPlan(null); }
  }
  function enqueue(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); setError(null); setMessage(null);
    try {
      if (pendingHistory.command || pendingHistory.error) throw new Error("Сначала повторите неподтверждённую команду или явно выберите новую.");
      if (pickedInstruments.length === 0) throw new Error("Выберите хотя бы один инструмент: вручную, импортом CSV или текущим листингом.");
      const range = replayRange(from, to);
      void sendHistory({ instrumentIds: pickedInstruments.map((instrument) => instrument.id).sort((a, b) => a - b), ...range, idempotencyKey: randomRequestId() });
    } catch (cause) { setError(errorText(cause)); }
  }
  function newHistoryIntent() {
    try { clearPendingHistoryCommand(); setPendingHistory({ command: null, error: null }); setError(null); setMessage("Предыдущая команда могла быть принята. Новая загрузка потребует отдельного подтверждения; прежняя работа не отменена."); }
    catch (cause) { setError(errorText(cause)); }
  }

  return <section aria-labelledby="history-heading" className="grid gap-5">
    <PageHeader id="history-heading" title="История и сбор" description={<>Загрузка истории и текущий сбор независимы от replay и live-сканера. Действия выполняются только по вашей команде. Время: {localTimezoneLabel()}.</>} />
    <PageSidebar label="Разделы «История и сбор»" items={HISTORY_TABS} value={tab} onValueChange={setTab}>
    {jobs.kind === "unreachable" && <Alert variant="destructive" role="alert">Статус массовых загрузок неизвестен ({jobs.detail}). Это не означает, что загрузок нет.</Alert>}
    {plans.kind === "unreachable" && <Alert variant="destructive" role="alert">Планы загрузки неизвестны ({plans.detail}). Это не означает, что планов нет.</Alert>}
    {plans.kind === "ready" && <HistoryPlanActivity plans={displayedPlans} />}
    {activePlans.length > 0 && <p role="status" className="text-sm text-muted-foreground">Активных планов загрузки: {activePlans.length}. Инструментов ожидают освобождения лимитов очереди: {pendingPlanItems}.</p>}
    {counts !== null && (activeJobs > 0
      ? <Alert variant="info" role="status">Идёт массовая загрузка истории: активных заданий {activeJobs} (в очереди {counts.queued}, выполняется {counts.running}, запрошена отмена {counts.cancel_requested}). Статус хранится на сервере и виден после перезагрузки страницы.</Alert>
      : <p role="status" className="text-sm text-muted-foreground">Активных raw-заданий загрузки сейчас нет. HTF может ещё ожидать или выполняться — смотрите отдельный прогресс планов. Постоянный ежеминутный сбор здесь не учитывается.</p>)}
    {(pendingHistory.command !== null || pendingHistory.error !== null) && <Alert variant="warning" role="status">
      <p>Подтверждение команды истории не получено. Повтор использует прежние инструменты, диапазон и идентичность; изменение полей формы не меняет этот повтор.</p>
      {pendingHistory.command && <p>Инструментов: {pendingHistory.command.instrumentIds.length}; {localTime(pendingHistory.command.fromUnix)} – {localTime(pendingHistory.command.toUnix)}.</p>}
      {pendingHistory.error && <p role="alert">{pendingHistory.error}</p>}
      <p>Новая команда может создать ещё один план: прежняя могла быть принята, её работа не отменяется.</p>
      <div className="mt-2 flex flex-wrap gap-2">{pendingHistory.command && <Button disabled={busy} variant="outline" onClick={() => { if (pendingHistory.command) void sendHistory(pendingHistory.command); }}>Повторить неподтверждённую команду</Button>}<Button disabled={busy} variant="outline" onClick={newHistoryIntent}>Новая команда вместо повтора</Button></div>
    </Alert>}
    {error && <Alert variant="destructive" role="alert">{error}</Alert>}
    {unconfirmedRetryError && <Alert variant="destructive" role="alert">Повтор ошибок плана #{unconfirmedRetryError.planId} не подтверждён: {unconfirmedRetryError.detail}. Новая явная отправка вернёт уже принятый повтор, если ответ был потерян.</Alert>}
    {message && <Alert variant="success" role="status">{message}</Alert>}

    <PageSidebarPanel value="upload" lazy><section className="grid gap-3" aria-labelledby="upload-heading">
      <SectionHeader id="upload-heading" title="Загрузить историю" description="Выберите инструменты вручную, импортом CSV без заголовка или текущим листингом Bybit, при необходимости отредактируйте список и подтвердите загрузку для выбранных дат. Один план подготавливает 1m и все 11 старших периодов для выбранных инструментов, используя сохранённые минуты. Загрузка истории не включает выключенный текущий сбор." />
      <div className="flex flex-wrap gap-2">
        <Button type="button" variant="outline" className="h-auto max-w-full whitespace-normal" disabled={busy} onClick={() => { void importListing(); }}>Импортировать текущий листинг Bybit (линейные USDT perpetual)</Button>
        <Button type="button" variant="outline" disabled={busy || symbols.trim().length === 0} onClick={() => { setSymbols(""); setMessage(null); }}>Очистить выбор</Button>
      </div>
      <InstrumentPicker catalog={instruments} symbols={symbols} onChange={(value) => { setSymbols(value); setMessage(null); }} disabled={busy || catalog.kind !== "ready"} limit={null} />
      <form className="grid gap-3" onSubmit={(event) => { void enqueue(event); }}>
        <div className="grid gap-3 sm:grid-cols-2">
          <Field label="Начало загрузки">{(control) => <Input type="datetime-local" required value={from} onChange={(event) => setFrom(utcMidnightOnDateChange(from, event.target.value))} {...control} />}</Field>
          <Field label="Конец загрузки">{(control) => <Input type="datetime-local" required value={to} onChange={(event) => setTo(endOfRangeDateChange(to, event.target.value))} {...control} />}</Field>
        </div>
        <p className="text-sm text-muted-foreground">Выбрано инструментов: {pickedInstruments.length}.</p>
        <div><Button type="submit" disabled={busy || pickedInstruments.length === 0 || pendingHistory.command !== null || pendingHistory.error !== null}>Создать план загрузки ({pickedInstruments.length})</Button></div>
      </form>
      {displayedPlans.length > 0 && <div className="overflow-x-auto"><Table>
        <caption className="text-left text-muted-foreground">Планы загрузки</caption>
        <TableHeader><TableRow><TableHead>План</TableHead><TableHead>Диапазон</TableHead><TableHead>Постановка инструментов</TableHead><TableHead>Инструментов: назначено / ждёт / ошибки</TableHead><TableHead numeric>Активных raw-заданий</TableHead><TableHead>Обработка raw → HTF</TableHead><TableHead>Действие</TableHead></TableRow></TableHeader>
        <TableBody>{displayedPlans.map((plan) => <TableRow key={plan.id}>
          <TableCell className="font-medium">#{plan.id}{plan.retryOfPlanId != null && <p className="text-xs">Повтор ошибок плана #{plan.retryOfPlanId}</p>}</TableCell>
          <TableCell>{localTime(plan.fromUnix)} – {localTime(plan.toUnix)}</TableCell>
          <TableCell><Badge variant={plan.status === "active" ? "info" : plan.status === "completed" ? "success" : "neutral"}>{plan.status === "active" ? "активен" : plan.status === "completed" ? "постановка завершена" : "отменён"}</Badge></TableCell>
          <TableCell numeric>{plan.counts.enqueued} / {plan.counts.pending} / {plan.counts.failed}</TableCell>
          <TableCell numeric>{plan.activeJobs}</TableCell>
          <TableCell><section aria-label={`Прогресс плана ${plan.id}`}><PipelineProgress pipeline={plan.pipeline} /></section></TableCell>
          <TableCell><div className="flex flex-wrap gap-2"><Button variant="outline" size="sm" onClick={() => setDetailPlanId((current) => current === plan.id ? null : plan.id)}>Инструменты плана {plan.id}</Button>
            {plan.retryPlanId != null && <Button variant="outline" size="sm" onClick={() => setDetailPlanId(plan.retryPlanId!)}>Повтор #{plan.retryPlanId}</Button>}
            {canRetryFailedHistoryPlan(plan) && <Button variant="outline" size="sm" disabled={busy || retryBusyPlan !== null}
              aria-label={`Повторить ошибки плана ${plan.id} (${plan.failedInstruments ?? 0})`} onClick={() => { void retryFailedHistory(plan); }}>
              {retryBusyPlan === plan.id ? "Отправка повтора…" : `Повторить ошибки (${plan.failedInstruments ?? 0})`}</Button>}
            {(plan.status === "active" || plan.pipeline?.status === "pending" || plan.pipeline?.status === "running") && <Button variant="outline" size="sm" disabled={busy || retryBusyPlan !== null} onClick={() => { void mutation(`/v1/history/backfill-plans/${plan.id}/cancel`, {}, "POST", `Отмена плана #${plan.id} запрошена: прекращается его потребность в raw/HTF. Сохранённая история и работа других планов/live не удаляются.`); }}>Отменить план {plan.id}</Button>}
          </div></TableCell>
        </TableRow>)}</TableBody>
      </Table></div>}
      {detailPlanId !== null && <PlanItems key={detailPlanId} planId={detailPlanId} revision={revision} instruments={instruments} active={tab === "upload"} />}
    </section></PageSidebarPanel>

    <PageSidebarPanel value="collection" lazy><section className="grid gap-3" aria-labelledby="collection-heading">
      <SectionHeader id="collection-heading" title="Текущий сбор свечей" description="Массовое управление минутным сбором и всеми 11 старшими периодами: выберите инструменты чек-боксами, «Все из БД» выбирает весь каталог, импорт листинга Bybit обновляет каталог биржи и добавляет её символы в выбор. Лимита на количество нет. После включения догоняющая обработка предшествует свежему состоянию." />
      <CollectionLiveOverview active={tab === "collection"} revision={revision} />
      <CoverageOverview revision={revision} />
      <div className="grid gap-3">
        <div><Button type="button" variant="outline" disabled={busy} onClick={() => { void importListingToCollection(); }}>Импортировать листинг для сбора</Button></div>
        <InstrumentPicker catalog={instruments} symbols={collectionSymbols} onChange={(value) => { setCollectionSymbols(value); setMessage(null); }} disabled={busy || catalog.kind !== "ready"} limit={null} />
        <div className="flex flex-wrap gap-2">
          <Button type="button" disabled={busy || collectionSelectionIds.length === 0} onClick={() => { void bulkSetCollection(true); }}>Включить сбор для выбранных ({collectionSelectionIds.length})</Button>
          <Button type="button" variant="outline" disabled={busy || collectionSelectionIds.length === 0} onClick={() => { void bulkSetCollection(false); }}>Выключить сбор для выбранных</Button>
          <Button type="button" variant="outline" disabled={busy || collectionSelectionIds.length === 0} onClick={() => { void startGapRepairs(); }}>Проверить и заполнить пропуски ({collectionSelectionIds.length})</Button>
        </div>
      </div>
      <div className="flex flex-wrap items-end gap-3">
        <Field label="Инструмент БД" className="min-w-56 flex-1 sm:max-w-md">{(control) => <Select value={instrumentId} disabled={catalog.kind !== "ready" || busy} onChange={(event) => setInstrumentId(event.target.value)} {...control}><option value="">Выберите инструмент</option>{instruments.map((instrument) => <option key={instrument.id} value={instrument.id}>{instrument.exchange} / {instrument.category} / {instrument.symbol} ({instrument.status})</option>)}</Select>}</Field>
        <Button variant="outline" disabled={busy} onClick={() => setRevision((value) => value + 1)}>Обновить историю</Button>
      </div>
      {catalog.kind === "loading" && <p className="text-sm text-muted-foreground">Загрузка каталога…</p>}{catalog.kind === "unreachable" && <Alert variant="destructive" role="alert">Каталог недоступен ({catalog.detail})</Alert>}
      {selected && <InstrumentCoverage key={selected.id} id={selected.id} revision={revision} />}
      {targets.kind === "loading" && <p className="text-sm text-muted-foreground">Загрузка состояния сбора…</p>}{targets.kind === "unreachable" && <Alert variant="destructive" role="alert">Состояние сбора неизвестно ({targets.detail}). Управление недоступно.</Alert>}
      {targets.kind === "ready" && <><p>{selected ? `Выбранный инструмент: ${target?.enabled ? "сбор включён" : "сбор выключен"}.` : "Выберите инструмент для управления сбором."}</p><div><Button variant="outline" disabled={busy || !selected} onClick={() => { if (selected) void mutation(`/v1/history/collection-targets/${selected.id}`, { enabled: !target?.enabled }, "PUT", "Настройка сбора сохранена."); }}>{target?.enabled ? "Отключить сбор" : "Включить сбор"}</Button></div>
        <div className="overflow-x-auto"><Table>
          <caption className="text-left text-muted-foreground">Первые 100 целей сбора из ответа API</caption>
          <TableHeader><TableRow><TableHead>Инструмент</TableHead><TableHead>Включён</TableHead><TableHead>Последняя собранная минута</TableHead></TableRow></TableHeader>
          <TableBody>{targets.data.targets.slice(0, 100).map((item) => <TableRow key={item.instrumentId}>
            <TableCell className="font-medium">{instrumentName(item.instrumentId)}</TableCell>
            <TableCell>{item.enabled ? "да" : "нет"}</TableCell>
            <TableCell>{item.lastCollectedUnix === null ? "нет данных" : localTime(item.lastCollectedUnix)}</TableCell>
          </TableRow>)}</TableBody>
        </Table>{targets.data.targets.length === 0 && <p>Цели сбора ещё не настроены.</p>}</div>
        {repairs.kind === "ready" && repairs.data.jobs.length > 0 && <div className="overflow-x-auto"><Table>
          <caption className="text-left text-muted-foreground">Операции ремонта пропусков (последние 100)</caption>
          <TableHeader><TableRow><TableHead>ID / инструмент</TableHead><TableHead>Статус</TableHead><TableHead numeric>Пропусков обработано</TableHead><TableHead numeric>Заполнено минут</TableHead><TableHead numeric>Подтверждено без торговли</TableHead><TableHead>Ошибка</TableHead></TableRow></TableHeader>
          <TableBody>{repairs.data.jobs.slice(0, 100).map((job) => <TableRow key={job.id}>
            <TableCell className="font-medium">#{job.id} · {job.symbol}</TableCell>
            <TableCell><Badge variant={job.status === "done" ? "success" : job.status === "failed" ? "danger" : job.status === "running" ? "info" : "neutral"}>{job.status === "queued" ? "в очереди" : job.status === "running" ? "выполняется" : job.status === "done" ? "завершено" : "ошибка"}</Badge></TableCell>
            <TableCell numeric>{job.gapsProcessed}</TableCell>
            <TableCell numeric>{job.filledMinutes}</TableCell>
            <TableCell numeric>{job.verifiedMinutes}</TableCell>
            <TableCell>{job.error && <span role="alert" className="block max-w-sm break-words text-danger">{job.error}</span>}</TableCell>
          </TableRow>)}</TableBody>
        </Table></div>}</>}
    </section></PageSidebarPanel>

    <PageSidebarPanel value="jobs" lazy><section className="grid gap-3" aria-labelledby="backfill-heading">
      <SectionHeader id="backfill-heading" title="Задания загрузки" description="Обновление каждые 3 секунды в видимой вкладке. Прогресс отражает checkpoint диапазона, не полноту свечей." />
      {counts !== null && <p className="text-sm text-muted-foreground">Активных: {activeJobs}. Завершено успешно: {counts.done}. С ошибкой: {counts.failed}. Отменено: {counts.cancelled}.</p>}
      {jobs.kind === "loading" && <p className="text-sm text-muted-foreground">Загрузка заданий…</p>}{jobs.kind === "unreachable" && <Alert variant="destructive" role="alert">Задания недоступны ({jobs.detail})</Alert>}
      {jobs.kind === "ready" && <div className="overflow-x-auto"><Table>
        <caption className="text-left text-muted-foreground">Первые 100 заданий загрузки из ответа API</caption>
        <TableHeader><TableRow><TableHead>ID / инструмент</TableHead><TableHead>Диапазон</TableHead><TableHead>Статус</TableHead><TableHead>Checkpoint</TableHead><TableHead>Действие</TableHead></TableRow></TableHeader>
        <TableBody>{jobs.data.jobs.slice(0, 100).map((job) => <TableRow key={job.id}>
          <TableCell className="font-medium">#{job.id} · {instrumentName(job.instrumentId)}</TableCell>
          <TableCell>{localTime(job.fromUnix)} – {localTime(job.toUnix)}</TableCell>
          <TableCell><Badge variant={job.status === "done" ? "success" : job.status === "failed" ? "danger" : job.status === "running" ? "info" : job.status === "cancel_requested" ? "warning" : "neutral"}>{job.status}</Badge>{job.error && <p className="mt-1 max-w-sm break-words text-xs text-danger" role="alert">{job.error}</p>}</TableCell>
          <TableCell>{job.checkpointUnix === null ? "ещё нет" : `${localTime(job.checkpointUnix)} (${Math.round(Math.max(0, Math.min(1, (job.checkpointUnix - job.fromUnix) / Math.max(1, job.toUnix - job.fromUnix))) * 100)}%)`}</TableCell>
          <TableCell>{["queued", "running", "cancel_requested"].includes(job.status) && <Button variant="outline" size="sm" disabled={busy || job.status === "cancel_requested"} onClick={() => { void mutation(`/v1/history/backfill-jobs/${encodeURIComponent(String(job.id))}/cancel`, {}, "POST", `Отмена задания #${job.id} запрошена.`); }}>Отменить загрузку {job.id}</Button>}</TableCell>
        </TableRow>)}</TableBody>
      </Table>{jobs.data.jobs.length === 0 && <p>Заданий загрузки пока нет.</p>}</div>}
    </section></PageSidebarPanel>
    <PageSidebarPanel value="aggregates" lazy><HistoryAggregates instruments={instruments} active={tab === "aggregates"} /></PageSidebarPanel>
    </PageSidebar>
  </section>;
}
