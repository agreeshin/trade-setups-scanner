import { useId, type ReactNode } from "react";
import { Checkbox } from "../components/ui/checkbox";
import { AnalyticsTrendControls } from "../components/analytics-trend-controls";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { InstrumentPicker, type CatalogInstrument } from "./instrument-picker";
import { ANALYTICS_SEARCH_FIELDS, restoreStudyDirection, type DomainDrafts, type ScopeDraft, type SearchField } from "./optimization-form";
import { localTimezoneLabel, nowOnTodayDateChange, type Algorithm } from "./platform-controls";
import { algorithmParameterLabel, formatParameter, groupIndicatorParameters, unlistedParameters } from "../lib/algorithm-parameters";
import { MAX_TRADE_HORIZON_MINUTES } from "../lib/trade-horizon";
import { EnumChoices, ParameterInput, TimeframeChoices, TriangleCheckbox, TriangleFlag } from "../components/algorithm-parameter-input";
import { groupTriangleParameters, triangleSide } from "../lib/triangle-parameter-groups";

function baselineHint(field: SearchField) {
  if (field.description) return field.description;
  switch (field.type) {
    case "enum": return "Выберите один вариант.";
    case "timeframe_list": return "Первый таймфрейм имеет наивысший приоритет. Добавляйте периоды и меняйте порядок стрелками.";
    case "timeframe_set": return "Непустой набор различных допустимых TF.";
    case "boolean": return "Включите или выключите параметр.";
    case "nullable": return "null — гейт отключён; 0 — отдельный числовой порог";
    default: return [field.min !== undefined ? `от ${field.min}` : "", field.max !== undefined ? `до ${field.max}` : "", field.type === "integer" ? "целое число" : "десятичная точка"].filter(Boolean).join(" ");
  }
}

function DomainControls({ fields, value, onChange, triangles = false, analytics = false }: { fields: SearchField[]; value: DomainDrafts; onChange: (next: DomainDrafts) => void; triangles?: boolean | "bullish" | "bearish"; analytics?: boolean }) {
  const triangleParameters = triangles && !analytics;
  const renderField = (field: SearchField) => {
    const label = algorithmParameterLabel(field);
    const draft = value[field.key]!;
    const Choices = field.type === "enum" ? EnumChoices : field.type === "timeframe_set" || field.type === "timeframe_list" ? TimeframeChoices : null;
    const hint = field.type === "enum" ? "Отметьте один или несколько вариантов" : field.type === "timeframe_list" ? "Каждый порядок таймфреймов — отдельный вариант" : field.type === "timeframe_set" ? "Каждый набор TF — отдельный вариант" : "Через запятую";
    const update = (patch: Partial<typeof draft>) => onChange({ ...value, [field.key]: { ...draft, ...patch } });
    return <fieldset key={field.key} className="grid min-w-0 gap-3 rounded-md border border-input p-3 sm:grid-cols-2">
      <legend className="max-w-full px-1 font-medium">{label}{field.unit && label === field.label ? ` (${field.unit})` : ""}</legend>
      {triangleParameters && field.type === "boolean" ? <TriangleFlag field={field} label={`Baseline: ${label}`} value={draft.baseline} hint={field.description} onChange={(baseline) => update({ baseline })} /> : <Field className="min-w-0 content-start" label={`Baseline: ${label}`} hint={baselineHint(field)}>
        {(control) => <ParameterInput {...control} field={field} label={`Baseline: ${label}`} value={draft.baseline} onChange={(baseline) => update({ baseline })} />}
      </Field>}
      <div className="grid min-w-0 content-start gap-2">
        {triangles ? <TriangleCheckbox label={`Подбирать: ${label}`} checked={draft.search} onChange={(search) => update({ search })}
          hint="Сравнить указанные варианты этого параметра. Если выключить, во всех расчётах останется исходное значение." />
          : <label className="flex items-center gap-2 text-sm"><Checkbox checked={draft.search} onCheckedChange={(checked) => update({ search: checked === true })} />Подбирать: {label}</label>}
        <fieldset className="min-w-0" disabled={!draft.search}>
          <Field label={`Значения: ${label}`} hint={`${hint}, до ${field.optimization?.maxChoices ?? 256} значений. При выключенном подборе используется исходное значение.`}>
            {(control) => Choices ? <Choices {...control} field={field} label={`Значения: ${label}`} value={draft.values} onChange={(values) => update({ values })} />
              : <Input {...control} maxLength={8192} value={draft.values} onChange={(event) => update({ values: event.target.value })} />}
          </Field>
        </fieldset>
      </div>
    </fieldset>;
  };
  const { ungrouped, groups } = triangleParameters ? groupTriangleParameters(fields, typeof triangles === "string" ? triangles : undefined) : groupIndicatorParameters(fields);
  return <div className="grid gap-3">
    {ungrouped.map(renderField)}
    {groups.map((group) => <section key={group.id} role="group" aria-label={`Настройки индикатора ${group.title}`} className="grid min-w-0 gap-3 rounded-lg border border-input p-3">
      <h4 className="font-semibold">{group.title}</h4>
      {group.fields.map(renderField)}
    </section>)}
  </div>;
}

/** Identical metadata/baseline/domain controls for manual and continuous research.
 * Only the period, frequency-list and locked causal maturity differ. */
export function OptimizationFields({ algorithm, scope, onScopeChange, catalog, ready, disabled, algorithmDomains, onAlgorithmDomainsChange, analyticsDomains, onAnalyticsDomainsChange, continuous = false, expectationControls }: {
  algorithm: Algorithm; scope: ScopeDraft; onScopeChange: (patch: Partial<ScopeDraft>) => void; catalog: CatalogInstrument[];
  ready: boolean; disabled: boolean; algorithmDomains: DomainDrafts; onAlgorithmDomainsChange: (next: DomainDrafts) => void;
  analyticsDomains: DomainDrafts; onAnalyticsDomainsChange: (next: DomainDrafts) => void; continuous?: boolean; expectationControls?: ReactNode;
}) {
  const expectationId = useId();
  const triangles = triangleSide(algorithm.id) ?? algorithm.id === "triangles";
  const numericFields: { key: "setupMaturity" | "horizonMinutes" | "minClosedPerCell" | "minSetupsPerDay" | "seed" | "maxTrials" | "maxSeconds"; label: string; min: number; max?: number; step?: number; hint?: string }[] = [
    { key: "setupMaturity", label: "Зрелость (фиксирована)", min: 0, max: 1, step: 0.1 },
    { key: "horizonMinutes", label: "Горизонт сделки, мин (фиксирован)", min: 1, max: MAX_TRADE_HORIZON_MINUTES },
    { key: "minClosedPerCell", label: "Минимум закрытых на ячейку", min: 1 },
    { key: "minSetupsPerDay", label: "Минимум сетапов в день", min: 0, step: 0.1, hint: "Среднее по всем выбранным инструментам за весь точный выбранный период сигналов, включая дробные дни и интервалы без сигналов. 0 отключает только частотный гейт." },
    { key: "seed", label: "Seed", min: 0 }, { key: "maxTrials", label: "Бюджет trials", min: 1, max: 4096 },
    { key: "maxSeconds", label: "Бюджет времени, секунд", min: 1, max: 86400 },
  ];
  return <fieldset disabled={disabled} className="grid min-w-0 gap-4">
    <legend className="mb-2 font-semibold"><span className="inline-flex items-center gap-2">Фиксированный scope
    {!continuous && <InfoNote>Время вводится в вашем часовом поясе: {localTimezoneLabel()}. Период считается по времени закрытия сигнала; границы кратны минуте. Конец периода не обрезает ожидание сделки.</InfoNote>}
    <InfoNote>Выбрано ячеек TP×SL: {scope.tpLevels.split(",").filter((item) => item.trim()).length} × {scope.slLevels.split(",").filter((item) => item.trim()).length}. Зрелость не подбирается и без кластеризации не применяется. Отсутствие порога и порог 0 — разные условия.</InfoNote></span></legend>
    <div className="grid gap-3 sm:grid-cols-2">
      {!continuous && <>
        <Field label="Начало периода сигналов">{(control) => <Input {...control} type="datetime-local" step={60} value={scope.from} onChange={(event) => onScopeChange({ from: event.target.value })} />}</Field>
        <Field label="Конец периода сигналов">{(control) => <Input {...control} type="datetime-local" step={60} value={scope.to} onChange={(event) => onScopeChange({ to: nowOnTodayDateChange(scope.to, event.target.value) })} />}</Field>
      </>}
      <Field label="Направление сделки">{(control) => <Select {...control} disabled={algorithm.studyDirections.length === 1} value={restoreStudyDirection(algorithm.studyDirections, scope.direction)} onChange={(event) => onScopeChange({ direction: event.target.value === "long" ? "long" : "short" })}>{algorithm.studyDirections.map((direction) => <option key={direction} value={direction}>{direction.toUpperCase()}</option>)}</Select>}</Field>
    </div>
    <InstrumentPicker catalog={catalog} symbols={scope.symbols} onChange={(symbols) => onScopeChange({ symbols })} disabled={!ready || disabled} limit={null} />
    <div className="grid gap-3 sm:grid-cols-2">
      <Field label="Уровни TP, %" hint="Уровни тейк-профита в процентах: от 1 до 64 значений через запятую, каждое больше 0 и не больше 100.">{(control) => <Input {...control} maxLength={8192} value={scope.tpLevels} onChange={(event) => onScopeChange({ tpLevels: event.target.value })} />}</Field>
      <Field label="Уровни SL, %" hint="Уровни стоп-лосса в процентах: до 64 значений, каждое больше 0 и не больше 100.">{(control) => <Input {...control} maxLength={8192} value={scope.slLevels} onChange={(event) => onScopeChange({ slLevels: event.target.value })} />}</Field>
      {numericFields.filter((field) => !continuous || field.key !== "minSetupsPerDay").map((field) => <Field key={field.key} label={field.label} hint={continuous && field.key === "setupMaturity" ? "Только первый сетап кластера. При выключенной кластеризации не применяется." : field.hint}>{(control) => <Input {...control} type="number" min={field.min} max={field.max} step={field.step ?? 1} disabled={continuous && field.key === "setupMaturity"} value={continuous && field.key === "setupMaturity" ? "0" : scope[field.key]} onChange={(event) => onScopeChange({ [field.key]: event.target.value })} />}</Field>)}
    </div>
    <div className="flex items-center gap-2"><h3 className="font-semibold">Параметры алгоритма · {algorithm.version}</h3>
    <InfoNote>Исходные значения взяты из сохранённой конфигурации, а не из несохранённых правок. Изменения действуют только внутри исследования. Сервер проверит ограничения по их совокупности.</InfoNote></div>
    <DomainControls fields={algorithm.fields} value={algorithmDomains} onChange={onAlgorithmDomainsChange} triangles={triangles} />
    {unlistedParameters(algorithm.params, algorithm.fields).map(([key, value]) => <p key={key} className="text-sm">{key}: {formatParameter(value)} (фиксирован)</p>)}
    <h3 className="font-semibold">Параметры аналитики</h3>
    <DomainControls analytics fields={ANALYTICS_SEARCH_FIELDS} value={analyticsDomains} onChange={onAnalyticsDomainsChange} triangles={triangles} />
    <section aria-labelledby={expectationId} className="grid min-w-0 gap-3">
      <div className="flex items-center gap-2"><h3 id={expectationId} className="font-semibold">Оптимизируемое матожидание</h3>
      <InfoNote>Метрика исследования задаётся один раз и не подбирается. Среднее за период, прогноз и смешанная оценка — разные величины. Если ячейку нельзя оценить, она не заменяется нулём и не исчезает.</InfoNote></div>
      <AnalyticsTrendControls mode={scope.trendMode ?? "mean"} bend={scope.trendBendDays ?? "linear"} disableMeanBend
        onBlendModeChange={() => onScopeChange({ trendMode: "blend" })} blendLambda={scope.trendBlendLambda ?? "0.7"}
        onBlendLambdaChange={(trendBlendLambda) => onScopeChange({ trendBlendLambda })}
        forecast={scope.forecast} onForecastChange={(forecast) => onScopeChange({ forecast, ...(forecast.method === "trend" ? { trendBendDays: forecast.bendDays } : {}) })}
        onModeChange={(trendMode) => onScopeChange({ trendMode })} onBendChange={(trendBendDays) => onScopeChange({ trendBendDays })} />
      {expectationControls}
      <Field label="Минимальный прогноз матрицы, R" hint="Минимальный прогноз всей матрицы для режима прогноза или смеси. По умолчанию 0. Для среднего действует отдельный порог.">
        {(control) => <Input {...control} type="number" min={0} max={100} step="any" value={scope.minForecastExpectancy ?? "0"} onChange={(event) => onScopeChange({ minForecastExpectancy: event.target.value })} />}
      </Field>
    </section>
  </fieldset>;
}
import { InfoNote } from "../components/ui/info-note";
