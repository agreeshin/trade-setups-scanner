import { useState } from "react";
import { AGGREGATE_TIMEFRAMES, aggregateLivePath, aggregateReadPath, parseAggregateLiveOverview,
  type AggregateJob, type AggregateLiveOverview, type AggregatePage, type AggregateReadSelection, type AggregateTimeframe, type LiveReadiness, type SavedAggregate } from "../lib/aggregate-api";
import { Alert } from "../components/ui/alert";
import { Badge } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Checkbox } from "../components/ui/checkbox";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { SectionHeader } from "../components/ui/page-header";
import { Select } from "../components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import type { CatalogInstrument } from "./instrument-picker";
import { endOfRangeDateChange, errorText, localTime, localTimezoneLabel, replayRange, utcMidnightOnDateChange } from "./platform-controls";
import { RouteActiveContext, useRouteActive } from "./route-active";
import { usePlatformPoll } from "./use-platform-poll";

const time = (value: number | null) => value === null ? "нет непрерывного префикса" : localTime(value);
const JOB_LABELS: Record<string, string> = { queued: "В очереди", running: "Выполняется", done: "Завершено", failed: "Ошибка", cancelled: "Отменено", cancel_requested: "Отмена запрошена" };
const REASONS: Record<string, string> = { no_real_minutes: "нет реальных минут", missing_first_minute: "нет первой минуты", missing_last_minute: "нет последней минуты", missing_internal_minutes: "пропуски внутри", verified_no_trade: "есть маркеры без торговли", instrument_lifecycle: "неполный период листинга" };

function AggregateRows({ rows }: { rows: SavedAggregate[] }) {
  return <div className="overflow-x-auto"><Table>
    <TableHeader><TableRow><TableHead>Период / UTC-интервал</TableHead><TableHead>Качество</TableHead><TableHead>Непрерывно по / максимум минуты</TableHead><TableHead>Свежесть</TableHead><TableHead>OHLCV / происхождение</TableHead></TableRow></TableHeader>
    <TableBody>{rows.map((row) => <TableRow key={`${row.current ? "head" : "closed"}:${row.timeframe}:${row.openTimeUnix}`}>
      <TableCell><p className="font-medium">{row.timeframe} · {row.current ? "текущая свеча (head)" : "история"}</p><p>{localTime(row.openTimeUnix)} – {localTime(row.endTimeUnix)}</p><p className="text-xs text-muted-foreground">Границы UTC, отображение: {localTimezoneLabel()}</p></TableCell>
      <TableCell><div className="flex flex-wrap gap-1"><Badge variant={row.timeClosed ? "neutral" : "info"}>{row.timeClosed ? "Закрыта по времени" : "Период не завершён"}</Badge><Badge variant={row.realComplete ? "success" : "warning"}>{row.realComplete ? "Полная реальными минутами" : "Неполная"}</Badge></div>
        <p>{row.realMinutes} / {row.expectedMinutes} реальных минут</p><p className="text-xs">Без торговли: {row.quality.noTradeMinutes ?? "неизвестно"}; пропущено: {row.quality.missingMinutes ?? "неизвестно"}.</p>
        {(row.quality.incompleteReasons ?? []).map((reason) => <p className="text-xs" key={reason}>{REASONS[reason] ?? reason}</p>)}</TableCell>
      <TableCell><p>{time(row.dataThroughUnix)} (граница исключена)</p><p className="text-xs text-muted-foreground">Максимум: {row.maxMinuteUnix === null ? "нет" : localTime(row.maxMinuteUnix)}. Не означает непрерывность.</p></TableCell>
      <TableCell>{row.current && <Badge variant={row.stale || !row.liveEnabled ? "warning" : "info"}>{!row.liveEnabled ? "Head устарел: live выключен" : row.stale ? "Live включён: head устарел" : "Live включён; проверьте задержку"}</Badge>}
        <p>Возраст расчёта: {row.materializationAgeSeconds} с</p><p>Задержка источника: {row.sourceLagSeconds === null ? "неизвестна" : `${row.sourceLagSeconds} с`}</p><p className="text-xs text-muted-foreground">Рассчитано: {row.computedAt}</p></TableCell>
      <TableCell>{row.candle ? <><p>O {row.candle.open} · H {row.candle.high} · L {row.candle.low} · C {row.candle.close}</p><p>V {row.candle.volume} · оборот {row.candle.quoteTurnover}</p></> : <p>Реальных цен нет; свеча не создана.</p>}
        <p className="max-w-sm break-words text-xs text-muted-foreground">{row.provenance.source ?? "Источник неизвестен"} · v{row.provenance.version ?? "?"} · нормализация {row.provenance.normalizationVersion ?? "?"} · epoch {row.provenance.sourceEpoch ?? "?"} · generation {row.provenance.sourceGeneration ?? "?"} · ревизия {row.revision}</p></TableCell>
    </TableRow>)}</TableBody>
  </Table></div>;
}

function SavedAggregateView({ input, revision, onPage }: { input: AggregateReadSelection; revision: number; onPage: (next: AggregateReadSelection) => void }) {
  const state = usePlatformPoll<AggregatePage>(aggregateReadPath(input, "coverage"), revision, input.includeCurrent && input.afterUnix === undefined ? 3000 : 0);
  if (state.kind === "loading") return <p role="status">Чтение сохранённых старших свечей…</p>;
  if (state.kind === "unreachable") return <Alert variant="destructive" role="alert">Качество и свежесть неизвестны ({state.detail}). Это не пустой полный ряд. При смене снимка начните просмотр заново.</Alert>;
  const page = state.data;
  return <section className="grid min-w-0 gap-3" aria-label="Сохранённые старшие свечи">
    <p className="break-words text-xs text-muted-foreground">Снимок {page.snapshot.epoch} / {page.snapshot.revision}. Проверено: {page.checkedAt}. Только сохранённое; чтение не рассчитывает и не догружает данные.</p>
    {page.candles.length === 0 && <p>Подходящих сохранённых исторических свечей нет. Это не подтверждает полноту исходных минут.</p>}
    {input.includeCurrent && page.heads.length === 0 && <p>Текущий head в выбранном диапазоне не сохранён. Пустой период не получает вымышленных цен.</p>}
    <AggregateRows rows={[...page.candles, ...page.heads]} />
    {page.nextCursorUnix !== null && <div><Button variant="outline" onClick={() => onPage({ ...input, afterUnix: page.nextCursorUnix!, snapshot: page.snapshot })}>Следующие 50 свечей</Button></div>}
  </section>;
}

function InstrumentAggregates({ instrument }: { instrument: CatalogInstrument }) {
  const [revision, setRevision] = useState(0);
  const jobs = usePlatformPoll<{ jobs: AggregateJob[] }>(`/v1/history/aggregates/jobs?instrumentId=${instrument.id}&limit=50`, revision);
  const status = usePlatformPoll<{ pendingJobs: number; dirtyInstruments: number; dirtyBytes: number; oldestDirtyAt: string | null }>(`/v1/history/aggregates/status?instrumentId=${instrument.id}`, revision);
  const [timeframe, setTimeframe] = useState<AggregateTimeframe>("1h");
  const [from, setFrom] = useState(""); const [to, setTo] = useState("");
  const [includePartial, setIncludePartial] = useState(false); const [includeCurrent, setIncludeCurrent] = useState(false);
  const [read, setRead] = useState<AggregateReadSelection | null>(null);
  const [error, setError] = useState<string | null>(null);
  function inspect() {
    setError(null);
    try { setRead({ instrumentId: instrument.id, timeframe, ...replayRange(from, to), includePartial, includeCurrent }); setRevision((value) => value + 1); }
    catch (cause) { setError(errorText(cause)); }
  }
  return <div className="grid min-w-0 gap-5">
    {error && <Alert variant="destructive" role="alert">{error}</Alert>}
    <section className="grid gap-3" aria-label="Сохранённое состояние агрегации">
      <SectionHeader title="Состояние агрегации" description="Сохранённые сведения выбранного инструмента. Включение сбора и догоняющая обработка сами по себе не подтверждают свежесть или полноту свечей." />
      <div><Button variant="outline" onClick={() => setRevision((value) => value + 1)}>Обновить сохранённое состояние</Button></div>
      {status.kind === "loading" && <p>Загрузка состояния агрегации…</p>}
      {status.kind === "ready" && <p className="text-sm text-muted-foreground">Ожидают/выполняются: {status.data.pendingJobs}; изменённых инструментов: {status.data.dirtyInstruments}; очередь изменений: {status.data.dirtyBytes} байт. Самое раннее изменение: {status.data.oldestDirtyAt ?? "нет"}. Включение live само по себе не доказывает свежесть.</p>}
      {status.kind === "unreachable" && <Alert role="alert" variant="destructive">Отставание агрегатора неизвестно ({status.detail}).</Alert>}
    </section>
    <section className="grid gap-3" aria-label="Просмотр качества старших свечей">
      <SectionHeader title="Сохранённые свечи, качество и свежесть" description="Обычное чтение возвращает только закрытые по времени свечи с полным покрытием реальными минутами. Маркеры без торговли не делают свечу полной." />
      <div className="grid gap-3 sm:grid-cols-2"><Field label="Начало просмотра">{(control) => <Input type="datetime-local" required value={from} onChange={(event) => setFrom(utcMidnightOnDateChange(from, event.target.value))} {...control} />}</Field><Field label="Конец просмотра">{(control) => <Input type="datetime-local" required value={to} onChange={(event) => setTo(endOfRangeDateChange(to, event.target.value))} {...control} />}</Field></div>
      <p className="text-sm text-muted-foreground">Ввод дат: {localTimezoneLabel()}. Диапазон [начало, конец); границы свечей — UTC: сутки с 00:00, неделя с понедельника, месяц календарный с первого числа. Неполная граница не становится полной свечой. Выбор периода и дат меняет только просмотр.</p>
      <div className="flex flex-wrap items-end gap-3"><Field label="Период просмотра">{(control) => <Select value={timeframe} onChange={(event) => setTimeframe(event.target.value as AggregateTimeframe)} {...control}>{AGGREGATE_TIMEFRAMES.map((tf) => <option key={tf}>{tf}</option>)}</Select>}</Field>
        <label className="inline-flex items-center gap-2 text-sm"><Checkbox checked={includePartial} onCheckedChange={(checked) => setIncludePartial(checked === true)} />Показывать неполные свечи</label><label className="inline-flex items-center gap-2 text-sm"><Checkbox checked={includeCurrent} onCheckedChange={(checked) => setIncludeCurrent(checked === true)} />Показывать текущую свечу (head)</label>
        <Button variant="outline" disabled={!from || !to} onClick={inspect}>Прочитать сохранённые свечи</Button></div>
      {read && <SavedAggregateView key={aggregateReadPath(read, "coverage")} input={read} revision={revision} onPage={setRead} />}
    </section>
    <section className="grid gap-3" aria-label="Задания старшей истории">
      <SectionHeader title="Задания старшей истории" description="Последние 50 заданий выбранного инструмента не являются прогрессом всего плана. Здесь только чтение каждые 3 секунды в видимой вкладке; управление загрузкой — в обычном плане истории." />
      {jobs.kind === "loading" && <p>Загрузка заданий агрегации…</p>}{jobs.kind === "unreachable" && <Alert role="alert" variant="destructive">Задания неизвестны ({jobs.detail}). Это не означает, что заданий нет.</Alert>}
      {jobs.kind === "ready" && (jobs.data.jobs.length === 0 ? <p>Заданий агрегации пока нет.</p> : <div className="overflow-x-auto"><Table><TableHeader><TableRow><TableHead>Задание / периоды</TableHead><TableHead>Диапазон / эффективные границы</TableHead><TableHead>Статус / прогресс</TableHead></TableRow></TableHeader><TableBody>{jobs.data.jobs.map((job) => <TableRow key={job.id}>
        <TableCell className="max-w-xs break-words">{job.id}<p>{job.timeframes.join(", ")}</p><p className="text-xs text-muted-foreground">{job.kind === "history" ? "Историческое" : job.kind === "live" ? "Live" : job.kind === "repair" ? "Обработка изменений" : `Неизвестный тип: ${job.kind}`}</p></TableCell><TableCell><p>{localTime(job.fromUnix)} – {localTime(job.toUnix)}</p><p className="text-xs text-muted-foreground">Эффективно: {localTime(job.effectiveFromUnix)} – {localTime(job.effectiveToUnix)}</p></TableCell>
        <TableCell><Badge variant={job.status === "done" ? "success" : job.status === "failed" ? "danger" : job.status === "running" ? "info" : "neutral"}>{JOB_LABELS[job.status] ?? `Неизвестное состояние: ${job.status}`}</Badge><p className="text-xs">Обработано по {localTime(job.cursorUnix)}; не сертификат полноты.</p>{job.error && <p role="alert" className="max-w-sm break-words text-xs text-danger">{job.error}</p>}</TableCell>
      </TableRow>)}</TableBody></Table></div>)}
    </section>
  </div>;
}

export function HistoryAggregates({ instruments, active }: { instruments: CatalogInstrument[]; active: boolean }) {
  const parentActive = useRouteActive();
  const [id, setId] = useState("");
  const instrument = instruments.find((item) => String(item.id) === id);
  return <RouteActiveContext.Provider value={active && parentActive}><section className="grid min-w-0 gap-4" aria-labelledby="aggregates-heading">
    <SectionHeader id="aggregates-heading" title="Старшие свечи" description="Необязательный просмотр сохранённых OHLCV, качества и свежести. Эта страница ничего не рассчитывает, не загружает и не переключает. Алгоритмы и исследования не меняются." />
    <p className="text-sm text-muted-foreground">Все 11 периодов подготавливаются обычной массовой загрузкой истории: выберите инструменты и даты в разделе «Загрузка истории». Прежнюю историю подготовьте одним обычным запуском загрузки — отдельной команды старших свечей нет.</p>
    <p className="text-sm text-muted-foreground">Выбор в разделе «Текущий сбор свечей» управляет минутным сбором и всеми 11 старшими периодами. Загрузка истории не включает выключенный сбор. Здесь можно только прочитать уже сохранённое состояние.</p>
    <Field label="Инструмент старших свечей" className="min-w-0 sm:max-w-xl">{(control) => <Select value={id} onChange={(event) => setId(event.target.value)} {...control}><option value="">Выберите существующий инструмент</option>{instruments.map((item) => <option value={item.id} key={item.id}>{item.exchange} / {item.category} / {item.symbol} ({item.status})</option>)}</Select>}</Field>
    {instrument ? <InstrumentAggregates key={instrument.id} instrument={instrument} /> : <p>Выберите инструмент из сохранённого каталога для просмотра. Выбор не запускает расчёт или загрузку.</p>}
  </section></RouteActiveContext.Provider>;
}

const LIVE_STATE_LABELS: Record<LiveReadiness, string> = {
  disabled: "Выключено", pending: "Ожидает обработки", warming: "Начальная сборка", catching_up: "Догоняет",
  waiting_raw: "Ожидание raw", throttled: "Ограничено ресурсами", fresh: "Актуально", failed: "Ошибка",
};
const LIVE_PHASE_LABELS = { bootstrap: "Начальная сборка", catchup: "Догоняющая обработка", fresh: "Свежий контур" };
const LIVE_WAIT_LABELS: Record<string, string> = {
  waiting_raw: "Ожидание сохранённых закрытых минут raw.",
  waiting_live_capacity: "Ожидание свободной ёмкости фоновой live-обработки.",
  waiting_raw_reserve_or_fresh_backpressure: "Фоновая обработка уступает raw-сбору и свежим данным.",
  waiting_database_bytes: "Ожидание доступного бюджета БД.",
  waiting_history_memory: "Для догрузки пока не хватает свободной памяти.",
};
const CAPACITY_REASONS = new Map([
  ["database", "нагрузка на PostgreSQL"], ["event_loop", "высокая занятость Node.js"],
  ["cpu", "число доступных процессоров"], ["recovery", "постепенное восстановление после нагрузки"],
  ["disabled", "выделенные обработчики отключены"],
]);
const savedTime = (value: number | null) => value === null ? "неизвестно" : localTime(value);

function LiveJobNotice({ job }: { job: NonNullable<AggregateLiveOverview["items"][number]["job"]> }) {
  if (!job.error) return null;
  const detail = job.error.length > 1000 ? `${job.error.slice(0, 1000)}… (сокращено)` : job.error;
  if (job.status !== "failed" && job.error.startsWith("waiting_")) return <p className="max-w-sm break-words text-xs text-muted-foreground">{LIVE_WAIT_LABELS[job.error] ?? `Ожидание фоновой обработки (${detail}).`}</p>;
  return <p role="alert" className="max-w-sm break-words text-xs text-danger">{detail}</p>;
}

function LiveTimeframes({ item }: { item: AggregateLiveOverview["items"][number] }) {
  return <section aria-label={`Периоды ${item.symbol}`} className="grid min-w-0 gap-3">
    <SectionHeader title={`Сохранённые периоды ${item.symbol}`} />
    <p className="text-xs text-muted-foreground">Отображение: {localTimezoneLabel()}; границы периодов UTC. Выключение не удаляет сохранённые heads, границы и checkpoint. Актуальность обработки не означает полноту реальных минут; точное качество — в read-only разделе «Старшие свечи».</p>
    <div className="min-w-0 overflow-x-auto"><Table>
      <TableHeader><TableRow><TableHead>Период / состояние</TableHead><TableHead>Начальная граница</TableHead><TableHead>Сохранённый head</TableHead><TableHead>Реальные минуты / непрерывность</TableHead><TableHead>Материализация</TableHead></TableRow></TableHeader>
      <TableBody>{item.timeframes.map((tf) => <TableRow key={tf.timeframe}>
        <TableCell><p className="font-medium">{tf.timeframe}</p><Badge variant={tf.state === "fresh" ? "success" : tf.state === "failed" ? "danger" : tf.state === "disabled" ? "neutral" : "warning"}>{LIVE_STATE_LABELS[tf.state]}</Badge><p className="text-xs">Проекция сбора: {tf.enabled ? "включена" : "выключена"}</p></TableCell>
        <TableCell>{savedTime(tf.floorUnix)}</TableCell>
        <TableCell>{tf.head ? <><p>{localTime(tf.head.openTimeUnix)} – {localTime(tf.head.endTimeUnix)}</p><p className="text-xs">Максимум минуты: {savedTime(tf.head.maxMinuteUnix)}</p></> : "Head не сохранён"}</TableCell>
        <TableCell>{tf.head ? <><p>{tf.head.realMinutes} / {tf.head.expectedMinutes} реальных минут</p><p className="text-xs">Непрерывно по: {tf.head.dataThroughUnix === null ? "нет непрерывного префикса" : localTime(tf.head.dataThroughUnix)} (граница исключена)</p></> : "Покрытие неизвестно"}</TableCell>
        <TableCell>{tf.head ? <><p>{tf.head.stale ? "Сохранённый head устарел" : "Head не помечен устаревшим"}</p><p className="text-xs">Источник обработан по: {savedTime(tf.head.sourceThroughUnix)}</p><p className="text-xs">Рассчитано: {localTime(Date.parse(tf.head.computedAt) / 1000)}</p>
          {tf.head.registrationToHeadMs != null && <p className="text-xs">От регистрации минуты до расчёта: {tf.head.registrationToHeadMs} мс</p>}</> : "неизвестно"}</TableCell>
      </TableRow>)}</TableBody>
    </Table></div>
  </section>;
}

function CollectionLivePage({ after, revision, onPage }: { after: number; revision: number; onPage: (after: number) => void }) {
  const state = usePlatformPoll<unknown>(aggregateLivePath(after > 0 ? { afterInstrumentId: after } : {}), revision);
  const [selectedId, setSelectedId] = useState<number | null>(null);
  if (state.kind === "loading") return <p role="status">Актуальность HTF неизвестна: чтение сохранённого обзора…</p>;
  if (state.kind === "unreachable") return <Alert variant="destructive" role="alert">Актуальность HTF неизвестна: обзор недоступен ({state.detail}). Это не отсутствие целей и не готовность. Обычное управление raw-сбором доступно независимо от обзора.</Alert>;
  let page: AggregateLiveOverview;
  try { page = parseAggregateLiveOverview(state.data); }
  catch (cause) { return <Alert variant="destructive" role="alert">Актуальность HTF неизвестна: {errorText(cause)} Обычное управление raw-сбором не отключено.</Alert>; }
  const selected = page.items.find((item) => item.instrumentId === selectedId);
  const capacity = page.catchupCapacity;
  return <>
    {capacity && <section aria-label="Фоновая догрузка" className="grid gap-1 text-sm">
      <p><strong>Фоновая догрузка по всем инструментам.</strong> Занято обработчиков: {capacity.busy}. Лимит для новых порций: {capacity.limit}. Настроено: {capacity.configured}, доступно по CPU: {capacity.cpuCeiling}.</p>
      <p className="text-xs text-muted-foreground">{capacity.limitedBy !== null && `Причина ограничения: ${CAPACITY_REASONS.get(capacity.limitedBy) ?? "неизвестна"}. `}
        {capacity.lastClaimMs === null ? "Время обработки пока неизвестно." : `Последняя порция: ${capacity.lastClaimMs} мс без ожидания в очереди.`}</p>
    </section>}
    <p role="status" className="text-sm">На этой странице инструментов: {page.items.length}; все 11 периодов актуальны: {page.items.filter((item) => item.timeframes.every((tf) => tf.state === "fresh")).length}. Это не итог по всем целям.</p>
    <p className="text-xs text-muted-foreground">Проверено: {localTime(Date.parse(page.checkedAt) / 1000)} ({localTimezoneLabel()}). Только серверное состояние «Актуально» подтверждает свежесть периода; включённость или фаза задания её не доказывают. Частичный head не обязательно означает отставание.</p>
    <div className="max-h-96 min-w-0 overflow-auto"><Table>
      <TableHeader className="sticky top-0 bg-background"><TableRow><TableHead>Инструмент / raw-сбор</TableHead><TableHead>Последняя / ожидаемая raw-минута</TableHead><TableHead>Актуальность HTF</TableHead><TableHead>Сохранённое live-задание</TableHead><TableHead>Просмотр</TableHead></TableRow></TableHeader>
      <TableBody>{page.items.map((item) => {
        const ready = item.timeframes.filter((tf) => tf.state === "fresh").length;
        return <TableRow key={item.instrumentId}>
          <TableCell><p className="font-medium">{item.symbol}</p><Badge variant={item.rawEnabled ? "info" : "neutral"}>{item.rawEnabled ? "Raw-сбор включён" : "Raw-сбор выключен"}</Badge>{item.rawWaiting && <p className="text-xs">Raw ожидает закрытые минуты</p>}</TableCell>
          <TableCell><p>{savedTime(item.rawLatestOpenTimeUnix)}</p><p className="text-xs">Ожидается: {localTime(item.expectedRawOpenTimeUnix)}</p>
            {item.rawRegistrationLagMs != null && <p className="text-xs">От закрытия до регистрации в БД: {item.rawRegistrationLagMs} мс</p>}</TableCell>
          <TableCell><p className="font-medium">Актуальны {ready} из {page.timeframes.length} периодов</p>{(Object.keys(LIVE_STATE_LABELS) as LiveReadiness[]).filter((status) => status !== "fresh").map((status) => {
            const count = item.timeframes.filter((tf) => tf.state === status).length;
            return count > 0 ? <p className="text-xs" key={status}>{LIVE_STATE_LABELS[status]}: {count}</p> : null;
          })}</TableCell>
          <TableCell>{item.job ? <><p className="max-w-xs break-all text-xs">{item.job.id}</p><p className="text-xs">{JOB_LABELS[item.job.status] ?? `Состояние: ${item.job.status}`}; фаза: {item.job.phase === null ? "неизвестна" : LIVE_PHASE_LABELS[item.job.phase]}</p><p className="text-xs">Checkpoint: {localTime(item.job.cursorUnix)}; цель: {savedTime(item.job.goalUnix)}</p><p className="text-xs">Допуск фоновой работы: {item.job.admitted ? "есть" : "нет"}. Обновлено: {localTime(Date.parse(item.job.updatedAt) / 1000)}</p><LiveJobNotice job={item.job} /></> : "Сохранённого live-задания нет"}</TableCell>
          <TableCell><Button variant="outline" size="sm" onClick={() => setSelectedId((id) => id === item.instrumentId ? null : item.instrumentId)}>Периоды {item.symbol}</Button></TableCell>
        </TableRow>;
      })}</TableBody>
    </Table></div>
    {page.items.length === 0 && <p>На этой странице нет сохранённых целей для обзора.</p>}
    <div className="flex flex-wrap gap-2">{after > 0 && <Button variant="outline" onClick={() => onPage(0)}>С первой страницы live</Button>}{page.nextAfterInstrumentId !== null && <Button variant="outline" onClick={() => onPage(page.nextAfterInstrumentId!)}>Следующие 100 целей live</Button>}</div>
    {selected && <LiveTimeframes item={selected} />}
  </>;
}

export function CollectionLiveOverview({ active, revision }: { active: boolean; revision: number }) {
  const [after, setAfter] = useState(0);
  const parentActive = useRouteActive();
  return <RouteActiveContext.Provider value={active && parentActive}><section className="grid min-w-0 gap-3" aria-label="Актуальность старших свечей в сборе">
    <SectionHeader title="Актуальность старших свечей в сборе" />
    <p className="text-sm text-muted-foreground">Только чтение. Единственное управление для raw и всех 11 старших периодов — обычное включение/выключение текущего сбора ниже. До 100 инструментов на странице; следующая заменяет предыдущую. Счётчики относятся только к этой странице, не ко всему каталогу.</p>
    <CollectionLivePage key={after} after={after} revision={revision} onPage={setAfter} />
  </section></RouteActiveContext.Provider>;
}
