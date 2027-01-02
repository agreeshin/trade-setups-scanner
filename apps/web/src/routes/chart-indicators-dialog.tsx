import { useEffect, useRef, useState, type FormEvent } from "react";
import { Eye, EyeOff, Plus, SlidersHorizontal, Trash2 } from "lucide-react";
import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { Checkbox } from "../components/ui/checkbox";
import { ColorPicker } from "../components/ui/color-picker";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle, DialogTrigger } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { InfoNote } from "../components/ui/info-note";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { indicatorParameterLabel } from "../lib/algorithm-parameters";
import { triangleHints, triangleParameterGroups } from "../lib/triangle-parameter-groups";
import { isTriangleComputation, isTriangleId, triangleBooleanKeys, type TriangleId } from "../lib/chart-indicators";
import { IMBALANCE_STYLE_KEYS, IMBALANCE_TIMEFRAMES, MAX_CHART_INDICATORS, TRIANGLE_BOOLEAN_KEYS, TRIANGLE_NUMBER_KEYS, TRIANGLE_TIMEFRAMES, createChartIndicator, defaultImbalanceStyles, defaultTriangleStyle, getIndicatorCatalog, indicatorColor, indicatorName, validImbalanceStyles, validImbalanceTimeframes, validTriangleParams, validTriangleStyle, type ChartIndicator, type ImbalanceStyles, type IndicatorCatalog, type IndicatorDefinition, type IndicatorId, type IndicatorLineStyle, type IndicatorParameter } from "../lib/chart-indicators";
import type { ChartTimeframe } from "../lib/chart-api";
import { randomRequestId } from "../lib/utils";
import { useRouteActive } from "./route-active";

const pivotTimeframes = [[1, "1m"], [2, "2m"], [5, "5m"], [10, "10m"], [15, "15m"], [30, "30m"], [60, "1h"], [120, "2h"], [240, "4h"], [1440, "1d"]] as const;
const imbalanceStyleLabels = { bearishOpen: "Медвежьи открытые", bullishOpen: "Бычьи открытые", bearishFilled: "Медвежьи закрытые", bullishFilled: "Бычьи закрытые" };
interface IndicatorCatalogs { v1: IndicatorCatalog; v2: IndicatorCatalog }
const addButtons = [
  { key: "pivot-high-ray", id: "pivot-high-ray", version: undefined, label: indicatorName("pivot-high-ray") },
  { key: "rsi-wilder", id: "rsi-wilder", version: undefined, label: indicatorName("rsi-wilder") },
  { key: "rsi-divergence", id: "rsi-divergence", version: undefined, label: indicatorName("rsi-divergence") },
  { key: "imbalance", id: "imbalance", version: undefined, label: indicatorName("imbalance") },
  { key: "triangles_bullish-v1", id: "triangles_bullish", version: 1, label: `${indicatorName("triangles_bullish")} v1` },
  { key: "triangles_bullish-v2", id: "triangles_bullish", version: 2, label: `${indicatorName("triangles_bullish")} v2` },
  { key: "triangles_bearish-v1", id: "triangles_bearish", version: 1, label: `${indicatorName("triangles_bearish")} v1` },
  { key: "triangles_bearish-v2", id: "triangles_bearish", version: 2, label: `${indicatorName("triangles_bearish")} v2` },
] as const;
function catalogDefinition(catalogs: IndicatorCatalogs | null, id: IndicatorId, version?: 1 | 2): IndicatorDefinition | undefined {
  const catalog = version === 1 ? catalogs?.v1 : catalogs?.v2;
  return catalog?.definitions.find((item) => item.id === id && (version === undefined || item.version === version));
}

function ImbalanceSettings({ indicator, definition, name, onChange }: { indicator: ChartIndicator; definition: IndicatorDefinition | undefined; name: string; onChange: (indicator: ChartIndicator) => void }) {
  const [error, setError] = useState<string | null>(null);
  const computation = indicator.computation;
  if (computation.definitionId !== "imbalance") return null;
  const styles = indicator.presentation.imbalanceStyles ?? defaultImbalanceStyles();
  const threshold = definition?.parameters.find((p) => p.name === "minWidthPercent");
  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); const data = new FormData(event.currentTarget);
    const text = (name: string) => { const value = data.get(name); return typeof value === "string" ? value.trim() : ""; };
    const timeframes = data.getAll("timeframes"); const minWidthPercent = Number(data.get("minWidthPercent"));
    const nextStyles = Object.fromEntries(IMBALANCE_STYLE_KEYS.map((key) => [key, {
      visible: data.has(`${key}.visible`),
      borderColor: text(`${key}.borderColor`), fillColor: text(`${key}.fillColor`),
      borderOpacity: Number(data.get(`${key}.borderOpacity`)), fillOpacity: Number(data.get(`${key}.fillOpacity`)), lineStyle: data.get(`${key}.lineStyle`),
      widths: Object.fromEntries(IMBALANCE_TIMEFRAMES.map((tf) => [tf, Number(data.get(`${key}.width.${tf}`))])),
    }])) as ImbalanceStyles;
    if (!definition || !validImbalanceTimeframes(timeframes) || !Number.isFinite(minWidthPercent) || minWidthPercent < 0
      || (threshold && threshold.kind !== "timeframes" && threshold.kind !== "boolean" && (minWidthPercent < threshold.minimum || minWidthPercent > threshold.maximum)) || !validImbalanceStyles(nextStyles)) {
      setError("Выберите хотя бы один период. Ширина — неотрицательный процент, непрозрачности — 0–100, толщина — 1–5, цвета — #RGB или #RRGGBB."); return;
    }
    setError(null); onChange({ ...indicator, computation: { instanceId: computation.instanceId, definitionId: "imbalance", version: 1, params: { timeframes, minWidthPercent } }, presentation: { ...indicator.presentation, imbalanceStyles: nextStyles } });
  }
  return <form onSubmit={apply} className="space-y-3">
    <fieldset className="flex flex-wrap gap-3"><legend className="mb-1 inline-flex items-center gap-1 text-xs font-medium">{indicatorParameterLabel("imbalance", "timeframes")}<InfoNote label="Пояснение: периоды зон">{definition?.parameters.find((parameter) => parameter.name === "timeframes")?.description ?? "Периоды графика, на которых ищутся зоны дисбаланса."}</InfoNote></legend>{IMBALANCE_TIMEFRAMES.map((tf) => <label key={tf} className="flex items-center gap-1.5 text-xs"><Checkbox name="timeframes" value={tf} defaultChecked={computation.params.timeframes.includes(tf)} />{tf}</label>)}</fieldset>
    <Field label={indicatorParameterLabel("imbalance", "minWidthPercent")} hint={threshold?.description ?? "Отсчитывается от исходной зоны; повторно к остаткам не применяется."}>{(control) => <Input {...control} name="minWidthPercent" type="number" required min={0} step="any" defaultValue={computation.params.minWidthPercent} />}</Field>
    {IMBALANCE_STYLE_KEYS.map((key) => <details key={key} className="rounded border border-input p-2"><summary className="cursor-pointer text-xs font-semibold">{imbalanceStyleLabels[key]}</summary><div role="group" aria-label={imbalanceStyleLabels[key]} className="mt-3 grid grid-cols-2 gap-3">
      <label className="col-span-2 flex items-center gap-1.5 text-xs"><Checkbox name={`${key}.visible`} defaultChecked={styles[key].visible !== false} />Показывать на графике</label>
      {([ ["borderColor", "Цвет границы"], ["fillColor", "Цвет заливки"] ] as const).map(([field, label]) => <Field key={field} label={label}>{(control) => <ColorPicker {...control} name={`${key}.${field}`} required maxLength={7} pattern="#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?" defaultValue={styles[key][field]} />}</Field>)}
      {([ ["borderOpacity", "Непрозрачность границы, %"], ["fillOpacity", "Непрозрачность заливки, %"] ] as const).map(([field, label]) => <Field key={field} label={label}>{(control) => <Input {...control} name={`${key}.${field}`} type="number" required min={0} max={100} step={1} defaultValue={styles[key][field]} />}</Field>)}
      <Field label="Тип границы">{(control) => <Select {...control} name={`${key}.lineStyle`} defaultValue={styles[key].lineStyle}><option value="solid">Сплошная</option><option value="dashed">Штриховая</option><option value="dotted">Пунктирная</option></Select>}</Field>
      {IMBALANCE_TIMEFRAMES.map((tf) => <Field key={tf} label={`Толщина ${tf}, px`}>{(control) => <Input {...control} name={`${key}.width.${tf}`} type="number" required min={1} max={5} step={1} defaultValue={styles[key].widths[tf]} />}</Field>)}
    </div></details>)}
    {error && <Alert role="alert" variant="destructive">{error}</Alert>}
    <Button type="submit" variant="outline" size="sm" disabled={!definition}>Применить {name}</Button>
  </form>;
}

const triangleBooleanLabels: Record<typeof TRIANGLE_BOOLEAN_KEYS[number], string> = {
  bullish: "Искать бычьи", bearish: "Искать медвежьи", bullishAscending: "Бычий восходящий", bullishDescending: "Бычий нисходящий", bullishSymmetrical: "Бычий симметричный",
  bearishAscending: "Медвежий восходящий", bearishDescending: "Медвежий нисходящий", bearishSymmetrical: "Медвежий симметричный", requirePole: "Требовать флагшток",
  requireVolumeFade: "Требовать затухание объёма", requireVolumeSpike: "Требовать рост объёма на пробое",
  requireOscillations: "Полноценные колебания",
  requirePoleCorrection: "Ограничить глубину коррекции флагштока", requireCounterCandle: "Ограничить откат одной свечой",
};
const triangleNumberLabels: Record<typeof TRIANGLE_NUMBER_KEYS[number], string> = {
  maxPoleCorrectionPct: "Максимальная глубина коррекции флагштока, %", maxCounterCandlePct: "Максимальный откат одной свечой, %",
  minUpperThirdPct: "Мин. свечей в верхней трети, %", minLowerThirdPct: "Мин. свечей в нижней трети, %", minTransitions: "Мин. переходов между третями",
  minPoleRatio: "Мин. импульс / высота", maxPoleBars: "Макс. длина флагштока", atrPeriod: "Период ATR", leftBars: "Опор слева", rightBars: "Опор справа",
  minWaveAtr: "Мин. волна, ATR", minBars: "Мин. длина, свечей", maxBars: "Макс. длина, свечей", minHeightAtr: "Мин. высота, ATR", touchAtr: "Допуск касания, ATR",
  minTouches: "Мин. касаний", minCompressionPct: "Мин. сжатие, %", flatPct: "Горизонтальность, %", minInsidePct: "Закрытий внутри, %",
  gapLeftMinutes: "Отступ слева, минут", gapRightMinutes: "Отступ справа, минут", breakoutAtr: "Запас пробоя, ATR", breakoutBars: "Закрытий для пробоя", volumeMultiplier: "Множитель объёма",
};
const triangleIntegerKeys = new Set<typeof TRIANGLE_NUMBER_KEYS[number]>(["minTransitions", "maxPoleBars", "atrPeriod", "leftBars", "rightBars", "minBars", "maxBars", "minTouches", "gapLeftMinutes", "gapRightMinutes", "breakoutBars"]);
const trianglePresets = [[4, 10], [4, 20], [5, 25], [6, 35], [8, 45]] as const;
const groupedTriangleKeys = new Set<string>(triangleParameterGroups.flatMap(({ keys }) => [...keys]));
const isDirectionGroup = ({ keys }: typeof triangleParameterGroups[number]) => keys[0] === "bullish" || keys[0] === "bearish";
const isTriangleFlag = (key: string): key is typeof TRIANGLE_BOOLEAN_KEYS[number] => Object.hasOwn(triangleBooleanLabels, key);
function triangleRange(key: typeof TRIANGLE_NUMBER_KEYS[number]): { min: number; max: number } {
  if (key === "atrPeriod") return { min: 1, max: 10_080 };
  if (["minBars", "maxBars", "maxPoleBars", "breakoutBars"].includes(key)) return { min: 1, max: 2048 };
  if (key === "leftBars" || key === "rightBars") return { min: 1, max: 256 };
  if (key === "minTouches") return { min: 4, max: 512 };
  if (key === "minTransitions") return { min: 0, max: 511 };
  if (key.endsWith("Pct")) return { min: 0, max: 100 };
  if (key === "gapLeftMinutes" || key === "gapRightMinutes") return { min: 0, max: 0xffff_ffff };
  return { min: 0, max: 10_000 };
}

function TriangleSettings({ indicator, definition, name, onChange }: { indicator: ChartIndicator; definition: IndicatorDefinition | undefined; name: string; onChange: (indicator: ChartIndicator) => void }) {
  const computation = indicator.computation as Extract<ChartIndicator["computation"], { definitionId: TriangleId }>;
  const side = computation.definitionId === "triangles_bullish" ? "bullish" : "bearish";
  const flags = triangleBooleanKeys(computation.definitionId);
  const [timeframes, setTimeframes] = useState<ChartTimeframe[]>(() => [...computation.params.timeframes]);
  const [candidate, setCandidate] = useState<ChartTimeframe>(TRIANGLE_TIMEFRAMES.find((tf) => !timeframes.includes(tf)) ?? "1m");
  const [minTouches, setMinTouches] = useState(computation.params.minTouches); const [minCompressionPct, setMinCompressionPct] = useState(computation.params.minCompressionPct);
  const [error, setError] = useState<string | null>(null); const style = indicator.presentation.triangleStyle ?? defaultTriangleStyle();
  const move = (index: number, direction: number) => setTimeframes((current) => { const next = [...current]; const target = index + direction; if (target < 0 || target >= next.length) return current; [next[index], next[target]] = [next[target]!, next[index]!]; return next; });
  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); const data = new FormData(event.currentTarget); const numeric = Object.fromEntries(TRIANGLE_NUMBER_KEYS.map((key) => [key, key === "minTouches" ? minTouches : key === "minCompressionPct" ? minCompressionPct : Number(data.get(key))]));
    const geometry = computation.version === 2 ? {
      multiScale: data.has("multiScale"), useWicks: data.has("useWicks"),
      minAmplitudePct: Number(data.get("minAmplitudePct")), minWaveTransitions: Number(data.get("minWaveTransitions")), minQuality: Number(data.get("minQuality")),
    } : {};
    const params = { timeframes, ...Object.fromEntries(flags.map((key) => [key, data.has(key)])), ...numeric, ...geometry };
    if (numeric.minUpperThirdPct! + numeric.minLowerThirdPct! > 100) {
      setError("Сумма долей свечей в верхней и нижней третях не должна превышать 100%."); return;
    }
    const text = (field: string) => { const value = data.get(field); return typeof value === "string" ? value.trim() : ""; };
    const nextStyle = { ...style, [`${side}Color`]: text(`${side}Color`), [`${side}Width`]: Number(data.get(`${side}Width`)), [`${side}LineStyle`]: text(`${side}LineStyle`),
      [`${side}ArrowColor`]: text(`${side}ArrowColor`), [`${side}TextColor`]: text(`${side}TextColor`), arrowSize: Number(data.get("arrowSize")), textSize: Number(data.get("textSize")),
      showTouches: data.has("showTouches"), showPole: data.has("showPole"), showAvailableAt: data.has("showAvailableAt"), showCompleted: data.has("showCompleted"), showInvalidated: data.has("showInvalidated") };
    if (!definition || !validTriangleParams(params, computation.definitionId, computation.version) || !validTriangleStyle(nextStyle)) { setError("Проверьте периоды без дублей, числовые пороги, цвета, толщину линий 1–5 и размеры меток."); return; }
    setError(null); onChange({ ...indicator, computation: { ...computation, params }, presentation: { ...indicator.presentation, triangleStyle: nextStyle } });
  }
  const preset = trianglePresets.find(([touches, compression]) => touches === minTouches && compression === minCompressionPct);
  const parameterDescription = (key: string) => definition?.parameters.find((parameter) => parameter.name === key)?.description;
  function numberField(key: typeof TRIANGLE_NUMBER_KEYS[number]) {
    const range = triangleRange(key);
    const presetValue = key === "minTouches" ? minTouches : key === "minCompressionPct" ? minCompressionPct : undefined;
    return <Field key={key} label={triangleNumberLabels[key]} hint={parameterDescription(key)} className="min-w-0">{(control) => <Input {...control} name={key} type="number" required {...range}
      step={triangleIntegerKeys.has(key) ? 1 : "any"} value={presetValue} defaultValue={presetValue === undefined ? computation.params[key] : undefined}
      onChange={key === "minTouches" ? (event) => setMinTouches(Number(event.target.value)) : key === "minCompressionPct" ? (event) => setMinCompressionPct(Number(event.target.value)) : undefined} />}</Field>;
  }
  function parameterGroup({ title, keys }: { title: string; keys: readonly (typeof TRIANGLE_BOOLEAN_KEYS[number] | typeof TRIANGLE_NUMBER_KEYS[number])[] }) {
    return <fieldset key={title} className="grid min-w-0 gap-2 rounded-md border border-input p-3 sm:grid-cols-2">
      <legend className="px-1 text-xs font-semibold">{title}</legend>
      {keys.map((key) => isTriangleFlag(key) ? <div key={key} className="col-span-full flex items-center justify-between gap-2">
        <label className="flex items-center gap-2 text-xs"><Checkbox name={key} defaultChecked={computation.params[key]} />{triangleBooleanLabels[key]}</label>
        <InfoNote label={`Пояснение: ${triangleBooleanLabels[key]}`}>{parameterDescription(key) ?? triangleHints[key]}</InfoNote>
      </div> : numberField(key))}
    </fieldset>;
  }
  return <form onSubmit={apply} className="space-y-3">
    <fieldset className="space-y-2"><legend className="text-xs font-medium">Периоды поиска, в приоритетном порядке</legend><ol className="space-y-1">{timeframes.map((tf, index) => <li key={tf} className="flex items-center gap-1 text-xs"><span className="w-10 font-medium">{tf}</span><Button type="button" variant="outline" size="sm" disabled={index === 0} onClick={() => move(index, -1)} aria-label={`Выше ${tf}`}>Выше</Button><Button type="button" variant="outline" size="sm" disabled={index === timeframes.length - 1} onClick={() => move(index, 1)} aria-label={`Ниже ${tf}`}>Ниже</Button><Button type="button" variant="ghost" size="sm" disabled={timeframes.length === 1} onClick={() => setTimeframes((current) => current.filter((value) => value !== tf))} aria-label={`Удалить период ${tf}`}>Удалить</Button></li>)}</ol>
      <div className="flex gap-2"><Select aria-label="Добавить период" value={candidate} onChange={(event) => setCandidate(event.target.value as ChartTimeframe)}>{TRIANGLE_TIMEFRAMES.filter((tf) => !timeframes.includes(tf)).map((tf) => <option key={tf} value={tf}>{tf}</option>)}</Select><Button type="button" variant="outline" size="sm" disabled={timeframes.includes(candidate) || timeframes.length === TRIANGLE_TIMEFRAMES.length} onClick={() => { if (!timeframes.includes(candidate)) { const next = [...timeframes, candidate]; setTimeframes(next); setCandidate(TRIANGLE_TIMEFRAMES.find((tf) => !next.includes(tf)) ?? candidate); } }}>Добавить период</Button></div>
    </fieldset>
    {parameterGroup({ title: "Направления и формы", keys: [`${side}Ascending`, `${side}Symmetrical`, `${side}Descending`] })}
    {computation.version === 2 && <fieldset className="grid min-w-0 gap-2 rounded-md border border-input p-3 sm:grid-cols-2">
      <legend className="px-1 text-xs font-semibold">Геометрия и качество</legend>
      <div className="flex items-center justify-between gap-2"><label className="flex items-center gap-2 text-xs"><Checkbox name="multiScale" defaultChecked={computation.params.multiScale} />Поиск на нескольких масштабах</label><InfoNote label="Пояснение: Поиск на нескольких масштабах">{parameterDescription("multiScale") ?? "Искать фигуры одновременно на нескольких таймфреймах и объединять подтверждения."}</InfoNote></div>
      <div className="flex items-center justify-between gap-2"><label className="flex items-center gap-2 text-xs"><Checkbox name="useWicks" defaultChecked={computation.params.useWicks} />Учитывать тени свечей</label><InfoNote label="Пояснение: Учитывать тени свечей">{parameterDescription("useWicks") ?? "Учитывать тени свечей при определении границ и экстремумов."}</InfoNote></div>
      <Field label="Минимальная амплитуда, %" hint={parameterDescription("minAmplitudePct")}>{control => <Input {...control} name="minAmplitudePct" type="number" min={1} max={100} required defaultValue={computation.params.minAmplitudePct} />}</Field>
      <Field label="Минимум переходов между границами" hint={parameterDescription("minWaveTransitions")}>{control => <Input {...control} name="minWaveTransitions" type="number" min={0} max={511} required defaultValue={computation.params.minWaveTransitions} />}</Field>
      <Field label="Минимальное качество, баллы" hint={parameterDescription("minQuality")}>{control => <Input {...control} name="minQuality" type="number" min={0} max={100} required defaultValue={computation.params.minQuality} />}</Field>
      <p className="self-center text-xs text-muted-foreground">От 0 до 100. Балл оценивает форму и импульс, а не вероятность прибыли.</p>
    </fieldset>}
    <Field label="Пресет касаний / сжатия">{(control) => <Select {...control} value={preset ? `${preset[0]}:${preset[1]}` : "custom"} onChange={(event) => { if (event.target.value === "custom") return; const [touches, compression] = event.target.value.split(":").map(Number); setMinTouches(touches!); setMinCompressionPct(compression!); }}><option value="4:10">4 / 10%</option><option value="4:20">4 / 20%</option><option value="5:25">5 / 25% (по умолчанию)</option><option value="6:35">6 / 35%</option><option value="8:45">8 / 45%</option><option value="custom">Расширенный</option></Select>}</Field>
    <details className="rounded border border-input p-2"><summary className="cursor-pointer text-xs font-semibold">Расширенные параметры расчёта</summary><div className="mt-3 grid gap-3">
      <p className="text-xs text-muted-foreground">Для каждого ограничения коррекции или отката нужен валидный флагшток, даже если «Требовать флагшток» выключено. Оба порога заданы в процентах от высоты импульса.</p>
      {triangleParameterGroups.filter((group) => !isDirectionGroup(group)).map(parameterGroup)}
      <fieldset className="grid min-w-0 gap-3 rounded-md border border-input p-3 sm:grid-cols-2">
        <legend className="px-1 text-xs font-semibold">Общие параметры поиска и пробоя</legend>
        {TRIANGLE_NUMBER_KEYS.filter((key) => !groupedTriangleKeys.has(key)).map(numberField)}
      </fieldset>
    </div></details>
    <details className="rounded border border-input p-2"><summary className="cursor-pointer text-xs font-semibold">Оформление линий и меток</summary><div className="mt-3 grid grid-cols-2 gap-3">
      {([ ["bullish", "Бычье"], ["bearish", "Медвежье"] ] as const).filter(([prefix]) => prefix === side).flatMap(([prefix, label]) => [<Field key={`${prefix}Color`} label={`${label}: цвет линий`}>{(control) => <ColorPicker {...control} name={`${prefix}Color`} defaultValue={style[`${prefix}Color`]} required />}</Field>, <Field key={`${prefix}Width`} label={`${label}: толщина линий`}>{(control) => <Input {...control} name={`${prefix}Width`} type="number" min={1} max={5} step={1} defaultValue={style[`${prefix}Width`]} required />}</Field>, <Field key={`${prefix}LineStyle`} label={`${label}: тип линий`}>{(control) => <Select {...control} name={`${prefix}LineStyle`} defaultValue={style[`${prefix}LineStyle`]}><option value="solid">Сплошная</option><option value="dashed">Штриховая</option><option value="dotted">Пунктирная</option></Select>}</Field>])}
      {([ ["bullishArrowColor", "Бычья стрелка"], ["bearishArrowColor", "Медвежья стрелка"], ["bullishTextColor", "Бычий текст"], ["bearishTextColor", "Медвежий текст"] ] as const).filter(([field]) => field.startsWith(side)).map(([field, label]) => <Field key={field} label={label}>{(control) => <ColorPicker {...control} name={field} defaultValue={style[field]} required />}</Field>)}
      <Field label="Размер стрелки, px">{(control) => <Input {...control} name="arrowSize" type="number" min={8} max={32} step={1} defaultValue={style.arrowSize} required />}</Field><Field label="Размер текста, px">{(control) => <Input {...control} name="textSize" type="number" min={8} max={24} step={1} defaultValue={style.textSize} required />}</Field>
      {([ ["showTouches", "Показывать опоры"], ["showPole", "Показывать флагшток"], ["showAvailableAt", "Показывать первое распознавание"], ["showCompleted", "Показывать завершённые"], ["showInvalidated", "Показывать разрушенные"] ] as const).map(([field, label]) => <label key={field} className="flex items-center gap-2 text-xs"><Checkbox name={field} defaultChecked={style[field]} />{label}</label>)}
    </div></details>
    {error && <Alert role="alert" variant="destructive">{error}</Alert>}<Button type="submit" variant="outline" size="sm" disabled={!definition}>Применить {name}</Button>
  </form>;
}

function IndicatorSettings({ indicator, index, definition, onChange, onRemove }: { indicator: ChartIndicator; index: number; definition: IndicatorDefinition | undefined; onChange: (indicator: ChartIndicator) => void; onRemove: () => void }) {
  const [error, setError] = useState<string | null>(null);
  const { computation, presentation } = indicator;
  const name = `${indicatorName(computation.definitionId)} ${index + 1}`;
  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (computation.definitionId === "imbalance" || isTriangleComputation(computation)) return;
    const data = new FormData(event.currentTarget);
    const number = (field: string) => Number(data.get(field));
    const text = (field: string) => { const value = data.get(field); return typeof value === "string" ? value : ""; };
    const color = text("color").trim(); const width = number("width"); const lineStyle = text("lineStyle") as IndicatorLineStyle;
    if (!definition || !indicatorColor(color) || !Number.isInteger(width) || width < 1 || width > 5 || !["solid", "dashed", "dotted"].includes(lineStyle)
      || !definition.parameters.every((parameter) => (parameter.kind === "integer" || parameter.kind === "number") && Number.isInteger(number(parameter.name)) && number(parameter.name) >= parameter.minimum && number(parameter.name) <= parameter.maximum)) {
      setError("Проверьте параметры: целые значения в указанных пределах, цвет #RGB или #RRGGBB, толщина 1–5."); return;
    }
    const overbought = computation.definitionId === "rsi-wilder" ? number("overbought") : presentation.overbought;
    const oversold = computation.definitionId === "rsi-wilder" ? number("oversold") : presentation.oversold;
    if (!Number.isFinite(overbought) || !Number.isFinite(oversold) || oversold < 0 || overbought > 100 || oversold >= overbought) { setError("Уровни RSI: 0 ≤ перепроданность < перекупленность ≤ 100."); return; }
    const bullishColor = text("bullishColor").trim(); const bearishColor = text("bearishColor").trim();
    const bullishOpacity = number("bullishOpacity"); const bearishOpacity = number("bearishOpacity");
    if (computation.definitionId === "rsi-divergence" && (!indicatorColor(bullishColor) || !indicatorColor(bearishColor)
      || !Number.isInteger(bullishOpacity) || bullishOpacity < 0 || bullishOpacity > 100 || !Number.isInteger(bearishOpacity) || bearishOpacity < 0 || bearishOpacity > 100)) {
      setError("Цвет полос — #RGB или #RRGGBB, непрозрачность — целое 0–100."); return;
    }
    const next = computation.definitionId === "pivot-high-ray"
      ? { ...computation, version: definition.version, params: { leftMinutes: number("leftMinutes"), rightMinutes: number("rightMinutes"), ...(definition.version === 2 ? { confirmationMinutes: number("confirmationMinutes") } : {}) } }
      : computation.definitionId === "rsi-wilder"
        ? { ...computation, params: { length: number("length") } }
        : { ...computation, params: { length: number("length"), leftBars: number("leftBars"), rightBars: number("rightBars"), maxLag: number("maxLag"), maxDistance: number("maxDistance"), minMultiplicity: number("minMultiplicity") } };
    const nextPresentation = computation.definitionId === "rsi-divergence"
      ? { color, width, lineStyle, overbought, oversold, bullishColor, bearishColor, bullishOpacity, bearishOpacity }
      : { color, width, lineStyle, overbought, oversold };
    setError(null); onChange({ ...indicator, computation: next, presentation: nextPresentation });
  }
  return <section aria-label={name} className="space-y-3 rounded-lg border border-input p-3">
    <div className="flex items-center justify-between gap-2"><h3 className="text-sm font-semibold">{name} <span className="text-xs font-normal text-muted-foreground">v{computation.version}</span></h3><div className="flex items-center gap-1">
      <Button type="button" variant="ghost" size="sm" aria-label={`${indicator.visible ? "Скрыть" : "Показать"} ${name}`} aria-pressed={indicator.visible} onClick={() => onChange({ ...indicator, visible: !indicator.visible })}>{indicator.visible ? <Eye className="size-3.5" aria-hidden="true" /> : <EyeOff className="size-3.5" aria-hidden="true" />}{indicator.visible ? "Скрыть" : "Показать"}</Button>
      <Button type="button" variant="ghost" size="icon" aria-label={`Удалить ${name}`} onClick={onRemove}><Trash2 className="size-3.5" aria-hidden="true" /></Button>
    </div></div>
    <p className="text-xs text-muted-foreground">{computation.definitionId === "pivot-high-ray" ? "Собственный таймфрейм экстремумов не зависит от периода графика. Вершины и перекрытия определяются по закрытым минутам." : computation.definitionId === "rsi-divergence" ? "Закрытые high/low и RSI выбранного таймфрейма. Зоны рассчитывает сервер; активная полоса идёт до последнего обработанного закрытия." : computation.definitionId === "imbalance" ? "Горизонтальные зоны выбранных периодов не зависят от периода графика. Сервер определяет границы и перекрытые части; открытые части продолжаются вправо." : computation.definitionId === "triangles" ? "Сохранённый двунаправленный индикатор. Для новых настроек добавьте бычьи или медвежьи треугольники." : isTriangleId(computation.definitionId) ? "Сервер ищет формирующиеся треугольники на упорядоченных периодах. График показывает фигуру, когда известно её направление." : "Закрытия выбранного таймфрейма. Шкала 0–100, прогрев и пробелы определяет сервер."}</p>
    {computation.definitionId === "imbalance" ? <ImbalanceSettings indicator={indicator} definition={definition} name={name} onChange={onChange} /> : computation.definitionId === "triangles" ? null : isTriangleComputation(computation) ? <TriangleSettings indicator={indicator} definition={definition} name={name} onChange={onChange} /> : <form onSubmit={apply} className="grid grid-cols-2 gap-3">
      {(definition?.parameters ?? []).filter((parameter): parameter is Extract<IndicatorParameter, { kind: "integer" | "number" }> => parameter.kind === "integer" || parameter.kind === "number").map((parameter) => parameter.name === "confirmationMinutes" && computation.definitionId === "pivot-high-ray" ? <Field key={parameter.name} label={indicatorParameterLabel("pivot-high-ray", parameter.name)} hint="Не зависит от периода графика.">
        {(control) => { const selected = computation.params.confirmationMinutes ?? parameter.default; return <Select {...control} name={parameter.name} defaultValue={String(selected)}>{pivotTimeframes.map(([minutes, label]) => <option key={minutes} value={minutes}>{label}</option>)}{!pivotTimeframes.some(([minutes]) => minutes === selected) && <option value={selected}>{selected}m</option>}</Select>; }}
      </Field> : <Field key={parameter.name} label={indicatorParameterLabel(computation.definitionId, parameter.name)} hint={parameter.description ?? `${parameter.minimum}–${parameter.maximum}`}>
        {(control) => <Input {...control} name={parameter.name} type="number" required step={1} min={parameter.minimum} max={parameter.maximum} defaultValue={computation.definitionId === "rsi-wilder" ? computation.params.length : computation.definitionId === "rsi-divergence" ? computation.params[parameter.name as keyof typeof computation.params] : parameter.name === "leftMinutes" ? computation.params.leftMinutes : parameter.name === "confirmationMinutes" ? computation.params.confirmationMinutes ?? parameter.default : computation.params.rightMinutes} />}
      </Field>)}
      <Field label="Цвет линии" hint="Выберите цвет линии.">{(control) => <ColorPicker {...control} name="color" required maxLength={7} pattern="#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?" defaultValue={presentation.color} />}</Field>
      <Field label="Толщина, px">{(control) => <Input {...control} name="width" type="number" required min={1} max={5} step={1} defaultValue={presentation.width} />}</Field>
      <Field label="Тип линии">{(control) => <Select {...control} name="lineStyle" defaultValue={presentation.lineStyle}><option value="solid">Сплошная</option><option value="dashed">Штриховая</option><option value="dotted">Пунктирная</option></Select>}</Field>
      {computation.definitionId === "rsi-wilder" && <>
        <Field label="Перекупленность">{(control) => <Input {...control} name="overbought" type="number" required min={0} max={100} step="any" defaultValue={presentation.overbought} />}</Field>
        <Field label="Перепроданность">{(control) => <Input {...control} name="oversold" type="number" required min={0} max={100} step="any" defaultValue={presentation.oversold} />}</Field>
        <div className="col-span-2 space-y-2 text-xs text-muted-foreground">
          <label className="flex items-center gap-2"><Checkbox disabled checked={false} />Дивергенции — недоступны</label>
          <label className="flex items-center gap-2"><Checkbox disabled checked={false} />На основе ценовых экстремумов — недоступно</label>
          <label className="flex items-center gap-2"><Checkbox disabled checked={false} />Bollinger Bands — недоступны</label>
          <p>Сервер ещё не реализует эти выходы RSI v1. Для зон добавьте отдельный индикатор «Дивергенция на RSI».</p>
        </div>
      </>}
      {computation.definitionId === "rsi-divergence" && <>
        <Field label="Цвет бычьей зоны" hint="Выберите цвет линии.">{(control) => <ColorPicker {...control} name="bullishColor" required maxLength={7} pattern="#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?" defaultValue={presentation.bullishColor ?? "#22c55e"} />}</Field>
        <Field label="Цвет медвежьей зоны" hint="Выберите цвет линии.">{(control) => <ColorPicker {...control} name="bearishColor" required maxLength={7} pattern="#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?" defaultValue={presentation.bearishColor ?? "#ef4444"} />}</Field>
        <Field label="Непрозрачность бычьей зоны, %">{(control) => <Input {...control} name="bullishOpacity" type="number" required min={0} max={100} step={1} defaultValue={presentation.bullishOpacity} />}</Field>
        <Field label="Непрозрачность медвежьей зоны, %">{(control) => <Input {...control} name="bearishOpacity" type="number" required min={0} max={100} step={1} defaultValue={presentation.bearishOpacity} />}</Field>
      </>}
      {error && <Alert variant="destructive" role="alert" className="col-span-2">{error}</Alert>}
      <Button type="submit" variant="outline" size="sm" disabled={!definition} className="col-span-2 justify-self-end">Применить {name}</Button>
    </form>}
  </section>;
}

/** Bounded settings are supplied by the workspace document. This dialog owns drafts only;
 * confirmed changes go through its parent and the single revisioned workspace writer. */
export function ChartIndicatorsDialog({ indicators, onChange, timeframe }: { indicators: ChartIndicator[]; onChange: (indicators: ChartIndicator[]) => void; timeframe: ChartTimeframe }) {
  const active = useRouteActive();
  const [open, setOpen] = useState(false);
  const [catalogs, setCatalogs] = useState<IndicatorCatalogs | null>(null);
  const cached = useRef<IndicatorCatalogs | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    if (!open || !active || cached.current) return;
    const controller = new AbortController();
    void Promise.all([getIndicatorCatalog(controller.signal, 1), getIndicatorCatalog(controller.signal, 2)]).then(([v1, v2]) => {
      if (!controller.signal.aborted) { const value = { v1, v2 }; cached.current = value; setCatalogs(value); setError(null); }
    }, (failure: unknown) => { if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Каталог индикаторов недоступен."); });
    return () => controller.abort();
  }, [open, active, retry]);
  const maximum = Math.min(MAX_CHART_INDICATORS, catalogs?.v2.limits.maxInstances ?? MAX_CHART_INDICATORS);
  useEffect(() => {
    if (!open || !active || !catalogs) return;
    document.querySelector<HTMLButtonElement>('[data-slot="dialog-content"] [data-testid="indicator-add-first"]')?.focus();
  }, [open, active, catalogs]);
  return <Dialog open={open && active} onOpenChange={setOpen}>
    <DialogTrigger asChild><Button variant="ghost" size="sm" className="h-8 gap-1 px-2 text-xs" aria-label="Индикаторы"><SlidersHorizontal className="size-3.5" aria-hidden="true" />Индикаторы{indicators.length > 0 ? ` (${indicators.length})` : ""}</Button></DialogTrigger>
    <DialogContent tabIndex={-1} className="sm:max-w-xl" onOpenAutoFocus={(event) => { event.preventDefault(); document.querySelector<HTMLElement>('[data-slot="dialog-content"]')?.focus(); }}>
      <DialogHeader><DialogTitle>Индикаторы</DialogTitle><DialogDescription>Общие для всех инструментов. Сохраняются в вашем рабочем месте; скрытие оставляет валидные настройки.</DialogDescription></DialogHeader>
      {error ? <Alert role="alert" variant="destructive">{error}<Button variant="outline" size="sm" onClick={() => { setError(null); setRetry((value) => value + 1); }}>Повторить каталог</Button></Alert> : !catalogs ? <p role="status">Загрузка каталога…</p> : null}
      <div className="overflow-x-auto rounded-md border border-input/60">
        <Table>
          <TableHeader><TableRow><TableHead>Индикатор</TableHead><TableHead className="w-14 text-right"><span className="sr-only">Добавить</span></TableHead></TableRow></TableHeader>
          <TableBody>{addButtons.map(({ key, id, version, label }) => {
            const definition = catalogDefinition(catalogs, id, version);
            const supported = definition?.input.chartTimeframes.includes(timeframe) && definition.outputs.some((output) => output.name === (id === "pivot-high-ray" ? "rays" : id === "rsi-divergence" ? "zones" : id === "imbalance" ? "imbalance-segments" : isTriangleId(id) ? "triangles" : "rsi") && output.availability === "implemented");
            const unavailable = catalogs && (!definition || !supported) ? `Версия ${version ? `v${version}` : "индикатора"} или таймфрейм ${timeframe} недоступны.` : null;
            return <TableRow key={key}>
              <TableCell><span className="font-medium">{label}</span>{unavailable && <p className="text-xs text-muted-foreground">{unavailable}</p>}</TableCell>
              <TableCell className="text-right"><Button data-testid={addButtons[0]?.key === key ? "indicator-add-first" : undefined} type="button" variant="outline" size="icon" className="size-8" aria-label={`Добавить ${label}`} disabled={!definition || !supported || indicators.length >= maximum} onClick={() => { if (definition && indicators.length < maximum) onChange([...indicators, createChartIndicator(definition, randomRequestId())]); }}><Plus className="size-4" aria-hidden="true" /></Button></TableCell>
            </TableRow>;
          })}</TableBody>
        </Table>
      </div>
      {indicators.length >= maximum && <p role="status" className="text-xs text-muted-foreground">Лимит {maximum} экземпляров, включая скрытые.</p>}
      {indicators.map((indicator, index) => <IndicatorSettings key={indicator.computation.instanceId} indicator={indicator} index={index} definition={isTriangleComputation(indicator.computation) ? catalogDefinition(catalogs, indicator.computation.definitionId, indicator.computation.version) : catalogDefinition(catalogs, indicator.computation.definitionId)} onChange={(next) => onChange(indicators.map((item) => item.computation.instanceId === next.computation.instanceId ? next : item))} onRemove={() => onChange(indicators.filter((item) => item.computation.instanceId !== indicator.computation.instanceId))} />)}
    </DialogContent>
  </Dialog>;
}
