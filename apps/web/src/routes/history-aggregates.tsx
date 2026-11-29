import { useState } from "react";
import { AGGREGATE_TIMEFRAMES, aggregateReadPath,
  type AggregateJob, type AggregatePage, type AggregateReadSelection, type AggregateTimeframe, type SavedAggregate } from "../lib/aggregate-api";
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
