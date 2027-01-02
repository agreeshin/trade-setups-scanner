import { Checkbox } from "../components/ui/checkbox";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { ParameterInput, TriangleFlag } from "../components/algorithm-parameter-input";
import { algorithmParameterDisplayLabel, getParameter, groupIndicatorParameters, parameterText, type AlgorithmParams, type ParameterField } from "../lib/algorithm-parameters";
import { groupTriangleParameters, triangleSide } from "../lib/triangle-parameter-groups";
import type { Algorithm, FixedAnalytics } from "./platform-controls";

/** Editable analytics contract shared by constant live profiles and historical run settings. */
export interface AnalyticsDraft { direction: "long" | "short"; tpPct: string; slPct: string; timeShiftMinutes: string; priceChangePct: string | null }

const numericGroups = [
  { title: "Цена и объём", keys: ["priceGrowthPct", "priceDropPct", "windowMinutes", "volumeMultiplier"] },
  { title: "Базовый объём", keys: ["baselineLongDays", "baselineShortDays"] },
  { title: "Качество данных и повторные сигналы", keys: ["cooldownMinutes", "maxGapPercent", "maxConsecutiveGapMinutes", "requiredRecentMinutes"] },
];

export function isTriangleAlgorithm(algorithm: Pick<Algorithm, "id" | "fields">): boolean {
  return triangleSide(algorithm.id) !== undefined || algorithm.id === "triangles"
    || (algorithm.fields ?? []).some((field) => field.key === "signalMode" && field.options?.includes("retest"));
}

export function defaultAnalytics(algorithm: Algorithm, saved: FixedAnalytics | null | undefined): AnalyticsDraft {
  const directions = algorithm.studyDirections ?? [];
  const direction = directions.length === 1 ? directions[0] : saved?.direction ?? directions[0] ?? "long";
  return {
    direction,
    tpPct: saved?.tpPct == null ? "" : String(saved.tpPct),
    slPct: saved?.slPct == null ? "" : String(saved.slPct),
    timeShiftMinutes: String(saved?.timeShiftMinutes ?? 0),
    priceChangePct: saved?.priceChangePct == null ? null : String(saved.priceChangePct),
  };
}

export function versionFields(algorithm: Algorithm, version: string): ParameterField[] {
  // Catalog cards without metadata expose no editable fields; defaults still apply.
  return (version === "2" ? algorithm.geometryDraft?.fields ?? algorithm.fields : algorithm.fields) ?? [];
}

export function versionDefaults(algorithm: Algorithm, version: string): AlgorithmParams {
  if (version === "2") return algorithm.geometryDraft?.params ?? algorithm.params ?? {};
  // `fixedParams` is the legacy constant-live snapshot; it is a v1 baseline only when that snapshot was v1.
  return (algorithm.fixedVersion === "1" ? algorithm.fixedParams ?? algorithm.params : algorithm.params) ?? {};
}

/** Field-keyed text draft of a typed parameter snapshot (profile or version defaults). */
export function paramsDraft(values: AlgorithmParams, fields: ParameterField[]): Record<string, string> {
  return Object.fromEntries(fields.map((field) => [field.key, parameterText(getParameter(values, field))]));
}

export function fieldGroups(algorithm: Algorithm, fields: ParameterField[]): { title: string; keys: string[] }[] {
  const triangles = isTriangleAlgorithm(algorithm);
  const indicatorParameters = triangles ? groupTriangleParameters(fields, triangleSide(algorithm.id)) : groupIndicatorParameters(fields);
  const general = triangles ? [] : numericGroups;
  const ungrouped = indicatorParameters.ungrouped.filter((field) => !general.some((group) => group.keys.includes(field.key)));
  return [...general, ...(ungrouped.length ? [{ title: "Другие параметры", keys: ungrouped.map((field) => field.key) }] : [])];
}

/** Indicator-domain groups (triangle flags, resistance extrema…) rendered as titled sections. */
export function indicatorGroups(algorithm: Algorithm, fields: ParameterField[]): { id: string; title: string; fields: ParameterField[] }[] {
  const triangles = isTriangleAlgorithm(algorithm);
  const parameters = triangles ? groupTriangleParameters(fields, triangleSide(algorithm.id)) : groupIndicatorParameters(fields);
  return parameters.groups;
}

export function AlgorithmParamFields({ algorithm, fields, params, onChange }: {
  algorithm: Algorithm; fields: ParameterField[]; params: Record<string, string>; onChange: (key: string, value: string) => void;
}) {
  const triangles = isTriangleAlgorithm(algorithm);
  const byKey = new Map(fields.map((field) => [field.key, field]));
  const render = (field: ParameterField) => {
    const label = algorithmParameterDisplayLabel(field);
    const flag = triangles && field.type === "boolean";
    return <Field key={field.key} label={label} hint={flag ? undefined : field.description}>{control => flag
      ? <TriangleFlag field={field} label={label} value={params[field.key] ?? ""} hint={field.description} onChange={(value) => onChange(field.key, value)} />
      : <ParameterInput {...control} field={field} label={label} numeric value={params[field.key] ?? ""} onChange={(value) => onChange(field.key, value)} />}</Field>;
  };
  return <>
    {fieldGroups(algorithm, fields).map((group) => <fieldset key={group.title} className="grid gap-3 sm:grid-cols-2">
      <legend className="px-1 text-sm font-semibold">{group.title}</legend>
      {group.keys.map((key) => byKey.get(key)).filter((field): field is ParameterField => field !== undefined).map(render)}
    </fieldset>)}
    {indicatorGroups(algorithm, fields).map((group) => <section key={group.id} role="group" aria-label={`Настройки индикатора ${group.title}`} className="grid min-w-0 gap-3 rounded-lg border border-input p-3">
      <h4 className="font-semibold">{group.title}</h4>
      <div className="grid gap-3 sm:grid-cols-2">{group.fields.map(render)}</div>
    </section>)}
  </>;
}

export function AnalyticsFields({ algorithm, analytics, disabled, onChange, legend = "Аналитика постоянного live" }: {
  algorithm: Algorithm; analytics: AnalyticsDraft; disabled: boolean; onChange: (patch: Partial<AnalyticsDraft>) => void; legend?: string;
}) {
  return <fieldset className="grid gap-3 sm:grid-cols-2" aria-label={legend}>
    <legend className="px-1 text-sm font-semibold">{legend}</legend>
    <p className="text-sm text-muted-foreground sm:col-span-2">Для новых сетапов. Заполните TP и SL вместе или оставьте оба поля пустыми для публикации без расчётного плана. Исследования и прошлые сетапы не изменятся.</p>
    {(algorithm.studyDirections?.length ?? 0) === 1 ? <p className="text-sm">Направление: <strong>{analytics.direction.toUpperCase()}</strong></p> : <Field label="Направление сделки">{control => <Select {...control} value={analytics.direction} onChange={(event) => {
      const direction = (algorithm.studyDirections ?? []).find((side) => side === event.target.value);
      if (direction) onChange({ direction });
    }}>{(algorithm.studyDirections ?? ["short", "long"] as const).map((side) => <option key={side} value={side}>{side.toUpperCase()}</option>)}</Select>}</Field>}
    <Field label="Сдвиг входа, мин" hint="Через сколько минут после сигнала открывать сделку: от 0 до 43 200 минут.">{control => <Input {...control} type="number" step="any" value={analytics.timeShiftMinutes} onChange={(event) => onChange({ timeShiftMinutes: event.target.value })} />}</Field>
    {(["tpPct", "slPct"] as const).map(key => <Field key={key} label={key === "tpPct" ? "TP, %" : "SL, %"} hint="На сколько процентов цена должна измениться в вашу пользу: больше 0 и не более 100%.">{control => <Input {...control} type="number" step="any" value={analytics[key]} onChange={(event) => onChange({ [key]: event.target.value })} />}</Field>)}
    <label className="flex items-center gap-2 text-sm sm:col-span-2"><Checkbox disabled={disabled} checked={analytics.priceChangePct !== null} onCheckedChange={(checked) => onChange({ priceChangePct: checked === true ? "0" : null })} />Учитывать смещение цены</label>
    {analytics.priceChangePct !== null && <>
      <Field label="Смещение цены, %" hint="Допустимое смещение цены при входе: от −100 до 1000%.">{control => <Input {...control} type="number" step="any" value={analytics.priceChangePct ?? ""} onChange={(event) => onChange({ priceChangePct: event.target.value })} />}</Field>
      <p className="text-sm text-muted-foreground">В момент входа цена должна быть {analytics.direction === "short" ? "не ниже цены сигнала плюс указанный процент (SHORT)" : "не выше цены сигнала минус указанный процент (LONG)"}; иначе сделка не открывается.</p>
    </>}
  </fieldset>;
}
