import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { Card } from "../components/ui/card";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle, DialogTrigger } from "../components/ui/dialog";
import { formatIsoDateTime } from "../lib/datetime-format";
import { localTime, localTimezoneLabel } from "./platform-controls";
import { qualityLabel, type ReplayQuality } from "./replay-quality";
import { formatParameter, type AlgorithmParams } from "../lib/algorithm-parameters";

export interface ReplayInstrument { exchange: string; category: string; symbol: string }
export interface PreflightResponse {
  checkedAt: string; algorithmVersion: string; requiredHistoryMinutes: number | null; requiredHistory?: "bounded_saved_frames" | "canonical_saved_prefix"; canRun: boolean;
  request: { instruments: ReplayInstrument[]; fromUnix: number; toUnix: number; algorithmId: string; algorithmVersion: string; params: AlgorithmParams; async: true };
  results: (ReplayInstrument & {
    cacheHit: boolean; status: "cached" | "ready" | "unavailable" | "not_found" | "no_usable_data";
    computedAt?: string; quality?: ReplayQuality | null; setupCount?: number; error?: string | null;
    coverage?: { instrumentId: number; fromUnix: number; toUnix: number; splitUnix: number; canonicalStart?: number | null; expectedMinutes: number; presentMinutes: number; missingMinutes: number; warmupExpectedMinutes: number; warmupPresentMinutes: number; signalExpectedMinutes: number; signalPresentMinutes: number; gaps: { fromUnix: number; toUnix: number }[]; gapCount: number; offset: number; limit: number; checkedAt: string; frames?: { timeframe: string; requiredBars: number; completeBars: number; latestComplete: boolean; startUnix: number | null }[] } | null;
  })[];
}

export function ReplayPreflight({ preview }: { preview: PreflightResponse }) {
  const empty = preview.results.filter(item => item.status === "no_usable_data").length;
  const errors = preview.results.filter(item => item.status === "unavailable" || item.status === "not_found").length;
  const versionMatches = preview.algorithmVersion === preview.request.algorithmVersion;
  return <Card asChild><section aria-label="Предварительная проверка" className="grid gap-3">
    <div className="flex items-center gap-2"><h2 className="text-lg font-semibold">Предварительная проверка данных</h2>
    <InfoNote>Это снимок на момент проверки. Данные и покрытие могут измениться до запуска; перед расчётом сервер повторно проверит их. Наличие минут не гарантирует пригодность по допускам алгоритма. Частичный расчёт по имеющимся данным разрешён; история автоматически не догружается.</InfoNote></div>
    <p className="text-sm">Проверено: {formatIsoDateTime(preview.checkedAt)}. Проверенная версия алгоритма: {preview.request.algorithmVersion}. Требуемая история: {preview.requiredHistory === "bounded_saved_frames" ? "bounded-прогрев по сохранённым свечам выбранных ТФ" : preview.requiredHistory === "canonical_saved_prefix" ? "канонический сохранённый префикс" : "не сообщено"}{preview.requiredHistoryMinutes === null ? "" : ` · ${preview.requiredHistoryMinutes} мин`}.</p>
    {!versionMatches && <Alert variant="destructive" role="alert">Сервер сообщил готовность версии {preview.algorithmVersion}, но проверенный запрос содержит версию {preview.request.algorithmVersion}. Повторите проверку перед запуском.</Alert>}
    <p className="text-sm">Период расчёта: {localTime(preview.request.fromUnix)} – {localTime(preview.request.toUnix)} ({localTimezoneLabel()}).</p>
    <details><summary className="cursor-pointer">Снимок параметров для подтверждения</summary><dl className="mt-2 grid gap-2 text-sm sm:grid-cols-2">{Object.entries(preview.request.params).map(([key, value]) => <div key={key}><dt className="break-words text-muted-foreground">{key}</dt><dd>{formatParameter(value)}</dd></div>)}</dl></details>
    {empty > 0 && <Alert variant="warning">Нет пригодных данных: {empty} из {preview.results.length}. {preview.canRun
      ? `Доступно для расчёта или из кеша: ${preview.results.length - empty}. В отчёте останутся все инструменты.`
      : "Проверьте выбранный период и состав инструментов."}</Alert>}
    {errors > 0 && <p>Не удалось проверить покрытие или найти инструмент: {errors}. Подробности в списке ниже.</p>}
    {preview.results.length > 0 && <Dialog>
      <DialogTrigger asChild><Button variant="outline" className="h-auto whitespace-normal py-2 text-left">Показать проверенные наборы свечей</Button></DialogTrigger>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>Проверенные наборы свечей</DialogTitle>
          <DialogDescription>Результаты предварительной проверки по каждому инструменту. Это снимок на момент проверки; кеш и покрытие могли уже измениться.</DialogDescription>
        </DialogHeader>
        <div className="grid gap-3">
          {preview.results.map((item) => <article key={`${item.exchange}/${item.category}/${item.symbol}`} className="grid gap-2 rounded-md border border-input/80 bg-background/40 p-3 text-sm">
            <h3 className="font-semibold">{item.exchange} / {item.category} / {item.symbol}</h3>
            {item.status === "cached" ? <>
              <p>Из кеша · Сетапов: {item.setupCount ?? "не сообщено"}</p>
              <p>Исходное вычисление: {item.computedAt ? formatIsoDateTime(item.computedAt) : "время не сохранено"}. Качество: {qualityLabel(item.quality)}.</p>
              <p className="text-muted-foreground">Покрытие истории повторно не запрашивалось. Это исходное качество кеша, а не текущая проверка данных.</p>
            </> : item.status === "ready" && item.coverage ? <>
              <p>Покрытие получено: {formatIsoDateTime(item.coverage.checkedAt)}. Имеется {item.coverage.presentMinutes} из {item.coverage.expectedMinutes} минут; отсутствует {item.coverage.missingMinutes}.</p>
              <p>Прогрев: {item.coverage.warmupPresentMinutes} из {item.coverage.warmupExpectedMinutes} минут. Период расчёта: {item.coverage.signalPresentMinutes} из {item.coverage.signalExpectedMinutes} минут.</p>
              {item.coverage.frames?.length ? <p className="text-muted-foreground">Свечи ТФ: {item.coverage.frames.map((frame) => `${frame.timeframe} ${frame.completeBars}/${frame.requiredBars}`).join(", ")}.</p> : null}
              <p className="text-muted-foreground">Входной диапазон: {localTime(item.coverage.fromUnix)} – {localTime(item.coverage.toUnix)}; граница прогрева: {localTime(item.coverage.splitUnix)}.</p>
              {item.coverage.canonicalStart != null && <p className="text-muted-foreground">Начало канонического префикса: {localTime(item.coverage.canonicalStart)}.</p>}
              {item.coverage.presentMinutes === 0 && <p>Проверено: в этом входном диапазоне истории нет. Это не ошибка доступности; пригодных минут может не оказаться.</p>}
              {item.coverage.missingMinutes > 0 && <p>Есть отсутствующие минуты. При подтверждении будет выполнен расчёт по имеющимся данным; итог может быть частичным или без пригодных минут.</p>}
              <details><summary className="cursor-pointer">Пропуски: показано {Math.min(50, item.coverage.gaps.length)} из {item.coverage.gapCount} интервалов</summary>
                <InfoNote>Предварительный список. Интервалы показаны по времени закрытия минуты в вашем часовом поясе; конец интервала не включается.</InfoNote>
                <ul className="mt-2 max-h-64 overflow-y-auto">{item.coverage.gaps.slice(0, 50).map((gap) => <li key={`${gap.fromUnix}-${gap.toUnix}`}>{localTime(gap.fromUnix)} – {localTime(gap.toUnix)}</li>)}</ul>
              </details>
            </> : <Alert variant="warning" role="alert">{item.status === "not_found" ? "Инструмент не найден" : item.status === "no_usable_data" ? "Нет пригодных данных для расчёта" : "Покрытие недоступно или не получено"}{item.error ? `: ${item.error}` : ". Это не означает пустую историю."}</Alert>}
          </article>)}
        </div>
      </DialogContent>
    </Dialog>}
    {!preview.canRun && <Alert variant="destructive" role="alert">Запуск недоступен: устраните ошибки проверки и проверьте данные снова.</Alert>}
  </section></Card>;
}
import { InfoNote } from "../components/ui/info-note";
