import { useRef, useState, useSyncExternalStore } from "react";
import { localTime, localTimezoneLabel, type ReplaySetupRow } from "./platform-controls";
import { Badge } from "../components/ui/badge";
import { SetupOutcomeBadge } from "../components/entity-status-badge";
import { EmptyState } from "../components/ui/empty-state";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { formatSetupRecommendation } from "../lib/setup-recommendation";
import { interfaceSettings, subscribeInterfaceSettings } from "../lib/datetime-format";
import { formatParameter } from "../lib/algorithm-parameters";
import { SetupRecommendationDialog, SetupRecommendationPreview, type SelectedSetupRecommendation } from "./setup-recommendation-preview";
import { SetupChartNavigationDialog } from "./setup-chart-navigation-dialog";
import type { SetupChartNavigationTarget } from "../lib/setup-chart-navigation";

const riskText = (value: number | null): string => value === null ? "—" : `${value >= 0 ? "+" : ""}${value.toFixed(2)} R`;
const riskClass = (value: number | null): string => value === null || value === 0 ? "text-muted-foreground" : value > 0 ? "text-success" : "text-danger";

function directionalTriangleSide(algorithmId: ReplaySetupRow["algorithmId"]) {
  return algorithmId === "triangles_bullish" ? "LONG" : algorithmId === "triangles_bearish" ? "SHORT" : null;
}

function DetectorBadge({ setup }: { setup: ReplaySetupRow }) {
  const side = directionalTriangleSide(setup.algorithmId);
  if (side) return <Badge variant={side === "LONG" ? "success" : "danger"} title={`Исходный ${side}-сетап детектора`} aria-label={`Исходный сетап ${side}`}>{side}</Badge>;
  if (setup.algorithmId === "resistance_short") return setup.direction === "short"
    ? <Badge variant="danger" title="Исходный SHORT-сетап детектора" aria-label="Исходный сетап SHORT">SHORT</Badge>
    : <Badge title="Исходное направление не сохранено или не поддерживается">Направление недоступно</Badge>;
  return <Badge title="Исходное нейтральное событие детектора">WATCH</Badge>;
}

export function SetupSavedDetails({ setup, showOutcome }: { setup: ReplaySetupRow; showOutcome: boolean }) {
  const metrics = setup.details;
  const outcome = setup.tradeOutcome;
  const native = setup.algorithmId === "resistance_short";
  const triangleSide = directionalTriangleSide(setup.algorithmId);
  const ratio = (value: string | null): string => value !== null && value.trim() !== "" && Number.isFinite(Number(value)) ? `${Number(value).toFixed(4)}×` : "нет базы/не определено";
  return <div className="min-w-0 text-sm">
    <dl className="mt-2 grid gap-2 text-xs">
      {setup.algorithmVersion !== undefined && <div><dt className="text-muted-foreground">Версия алгоритма</dt><dd className="tabular-nums">{setup.algorithmVersion}</dd></div>}
      {native ? <>
        <div><dt className="text-muted-foreground">Направление raw-сетапа</dt><dd>{setup.direction === "short" ? "SHORT" : "Недоступно"}</dd></div>
        <div><dt className="text-muted-foreground">Score сопротивлений</dt><dd className="tabular-nums">{typeof setup.score === "number" && Number.isSafeInteger(setup.score) && setup.score >= 0 ? setup.score : "Недоступно"}</dd></div>
      </> : triangleSide ? <div><dt className="text-muted-foreground">Направление сетапа</dt><dd>{triangleSide}</dd></div> : metrics ? <>
        <div><dt className="text-muted-foreground">Изменение цены (%)</dt><dd className="tabular-nums">{metrics.growthPct === null ? "не определено" : `${metrics.growthPct}%`}</dd></div>
        <div><dt className="text-muted-foreground">Оборот к длинной базе</dt><dd className="tabular-nums">{ratio(metrics.volumeLongRatio)}</dd></div>
        <div><dt className="text-muted-foreground">Оборот к короткой базе</dt><dd className="tabular-nums">{ratio(metrics.volumeShortRatio)}</dd></div>
        <div><dt className="text-muted-foreground">Сработавшая ветвь объёма (OR)</dt><dd>{metrics.overLong && metrics.overShort ? "Обе базы" : metrics.overLong ? "Длинная база" : metrics.overShort ? "Короткая база" : "Ни одна"}</dd></div>
        <div><dt className="text-muted-foreground">Пропущено минут</dt><dd className="tabular-nums">{metrics.missingMinutes}</dd></div>
      </> : <div><dt className="text-muted-foreground">Метрики сетапа</dt><dd>Не сохранены для этой записи.</dd></div>}
    </dl>
    {showOutcome && outcome && <div className="mt-3"><h3 className="text-xs font-medium">Результат сделки</h3><dl className="mt-1 grid gap-1">
      <div><dt className="text-muted-foreground">Статус сделки</dt><dd><SetupOutcomeBadge status={outcome.status} /></dd></div>
      <div><dt className="text-muted-foreground">Закрытие сделки ({localTimezoneLabel()})</dt><dd className="tabular-nums">{outcome.closeTimeUnix === null ? "—" : localTime(outcome.closeTimeUnix)}</dd></div>
      <div><dt className="text-muted-foreground">Цена закрытия сделки</dt><dd className="tabular-nums">{outcome.closePrice === null ? "—" : String(outcome.closePrice)}</dd></div>
      <div><dt className="text-muted-foreground">Рассчитано</dt><dd className="tabular-nums">{localTime(outcome.evaluatedAtUnix)}</dd></div>
      <div><dt className="text-muted-foreground">Данные учтены по</dt><dd className="tabular-nums">{localTime(outcome.observedThroughUnix)}</dd></div>
    </dl></div>}
    {setup.params !== undefined && <div className="mt-3"><h3 className="text-xs font-medium">Параметры алгоритма</h3><dl className="mt-1 grid gap-1">{Object.entries(setup.params).map(([key, value]) => <div key={key} className="break-words"><dt className="text-muted-foreground">{key}</dt><dd>{formatParameter(value)}</dd></div>)}</dl></div>}
  </div>;
}

function SetupDetails({ setup, showOutcome }: { setup: ReplaySetupRow; showOutcome: boolean }) {
  return <details className="mt-1.5 min-w-48 rounded-sm border border-input/60 bg-muted/20 px-2.5 py-2 text-xs">
    <summary className="cursor-pointer select-none font-medium text-muted-foreground transition-colors hover:text-foreground">Подробности {setup.symbol}</summary>
    <SetupSavedDetails setup={setup} showOutcome={showOutcome} />
  </details>;
}

export function SetupTable({ setups, showOutcomes = false }: { setups: ReplaySetupRow[]; showOutcomes?: boolean }) {
  useSyncExternalStore(subscribeInterfaceSettings, interfaceSettings, interfaceSettings);
  const [selection, setSelection] = useState<SelectedSetupRecommendation | null>(null);
  const [chartTarget, setChartTarget] = useState<SetupChartNavigationTarget | null>(null);
  const container = useRef<HTMLDivElement>(null);
  return <div ref={container} role="region" aria-label="Список сетапов" tabIndex={-1} className="min-w-0">
    {selection && <SetupRecommendationDialog selection={selection} onClose={() => setSelection(null)} onRestoreFocus={() => (document.getElementById(selection.triggerId) ?? container.current)?.focus()} />}
    {!setups.length ? <EmptyState className="mt-3" title="Сетапы не найдены." /> : <div className="mt-1 overflow-x-auto rounded-md border border-input/60">
    <Table>
      <caption className="px-3 py-2 text-left text-xs text-muted-foreground">Время: {localTimezoneLabel()}</caption>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead>Инструмент</TableHead>
          <TableHead>Тип</TableHead>
          <TableHead>Начало</TableHead>
          <TableHead>{showOutcomes ? "Закрытие сигнала" : "Закрытие"}</TableHead>
          <TableHead className="text-right">Опорная цена close</TableHead>
          {showOutcomes && <TableHead numeric>Результат сделки</TableHead>}
          <TableHead>Алгоритм</TableHead>
          <TableHead>Ссылки</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>{setups.map((setup, index) => <TableRow key={setup.id ?? `${setup.exchange}-${setup.symbol}-${setup.algorithmId}-${setup.closeTimeUnix}-${index}`}>
        <TableCell className="font-medium"><span className="whitespace-nowrap">{setup.exchange} · </span><button type="button" className="cursor-pointer font-medium text-primary underline-offset-4 transition-colors hover:text-foreground hover:underline" aria-label={`Открыть график ${setup.symbol}`} onClick={() => setChartTarget({ exchange: setup.exchange, ...(setup.category === undefined ? {} : { category: setup.category }), symbol: setup.symbol, atUnix: setup.closeTimeUnix })}>{setup.symbol}</button></TableCell>
        <TableCell><div className="flex flex-wrap gap-1">
          <DetectorBadge setup={setup} />
          {setup.recommendation && formatSetupRecommendation(setup)?.kind === "ready" && <Badge variant={setup.recommendation.direction === "short" ? "danger" : "success"} aria-label={`Рекомендация ${setup.recommendation.direction.toUpperCase()}`}>{setup.recommendation.direction.toUpperCase()}</Badge>}
        </div></TableCell>
        <TableCell className="whitespace-nowrap tabular-nums">{localTime(setup.openTimeUnix)}</TableCell>
        <TableCell className="whitespace-nowrap tabular-nums">{localTime(setup.closeTimeUnix)}</TableCell>
        <TableCell numeric>{setup.closePrice}</TableCell>
        {showOutcomes && <TableCell numeric><div className={`font-medium ${riskClass(setup.tradeOutcome?.riskReturn ?? null)}`}>{riskText(setup.tradeOutcome?.riskReturn ?? null)}</div><SetupOutcomeBadge status={setup.tradeOutcome?.status} recommended={!!setup.recommendation} /></TableCell>}
        <TableCell><SetupRecommendationPreview setup={setup} onOpen={setSelection} dialogOpen={selection !== null} /><SetupDetails setup={setup} showOutcome={showOutcomes} /></TableCell>
        <TableCell><div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          {setup.exchange === "bybit" && setup.category === "linear" ? <><a className="text-primary underline-offset-4 hover:underline" href={`https://www.tradingview.com/chart/?symbol=${encodeURIComponent(`BYBIT:${setup.symbol}.P`)}`} target="_blank" rel="noopener noreferrer">TradingView</a><a className="text-primary underline-offset-4 hover:underline" href={`https://www.bybit.com/trade/usdt/${encodeURIComponent(setup.symbol)}`} target="_blank" rel="noopener noreferrer">Bybit</a></> : <span className="text-muted-foreground">Нет внешних ссылок</span>}
        </div></TableCell>
      </TableRow>)}</TableBody>
    </Table>
    </div>}
    {chartTarget !== null && <SetupChartNavigationDialog target={chartTarget} onClose={() => setChartTarget(null)} restoreFocus={() => container.current?.focus()} />}
  </div>;
}
