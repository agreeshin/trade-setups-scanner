import { useCallback, useEffect, useId, useMemo, useRef, useState, type FormEvent } from "react";
import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { StatusDot } from "../components/ui/badge";
import { Checkbox } from "../components/ui/checkbox";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { PageSidebar, PageSidebarPanel } from "../components/ui/page-sidebar";
import { InfoNote } from "../components/ui/info-note";
import { Separator } from "../components/ui/separator";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "../components/ui/tabs";
import { fetchPlatform, type PlatformState } from "../lib/platform-api";
import { formatIsoDateTime } from "../lib/datetime-format";
import type { OptimizationStudyAction } from "../lib/optimization-api";
import { isContinuousWorkActive } from "../lib/continuous-api";
import { algorithmDisplayName, errorText, parseFixedAnalytics, writePlatform, type Algorithm } from "./platform-controls";
import { AlgorithmOptimizer, OptimizationDraftButton, OptimizationStudyDialog } from "./algorithm-optimizer";
import { OptimizationDeleteDialog, OptimizationHistory } from "./optimization-history";
import { useOptimizationStudies, type OptimizationController } from "./use-optimization-studies";
import { useContinuousStudy } from "./use-continuous-study";
import { useAdaptiveProfiles } from "./use-adaptive-profiles";
import { AlgorithmTelegram, inheritedChannels, useTelegramRegistry } from "./telegram-channels";
import { AdaptiveLive, AdaptiveProfiles, ContinuousControls, ContinuousResearch } from "./continuous-study";
import { ContinuousHistoryCleanup } from "./continuous-history-cleanup";
import { algorithmParameterDisplayLabel, getParameter, groupIndicatorParameters, parameterText, parseParameter, setParameter } from "../lib/algorithm-parameters";
import { ParameterInput, TriangleCheckbox, TriangleFlag } from "../components/algorithm-parameter-input";
import { groupTriangleParameters, triangleSide } from "../lib/triangle-parameter-groups";

const groups = [
  { title: "Цена и объём", keys: ["priceGrowthPct", "priceDropPct", "windowMinutes", "volumeMultiplier"] },
  { title: "Базовый объём", keys: ["baselineLongDays", "baselineShortDays"] },
  { title: "Качество данных и повторные сигналы", keys: ["cooldownMinutes", "maxGapPercent", "maxConsecutiveGapMinutes", "requiredRecentMinutes"] },
];

function AlgorithmHeading({ algorithm }: { algorithm: Algorithm }) {
  return <div className="flex min-w-0 items-center justify-center gap-2 text-center"><h3 className="min-w-0 text-lg font-semibold">{algorithmDisplayName(algorithm)} · {algorithm.version}</h3><InfoNote label="Описание алгоритма">{algorithm.description}</InfoNote></div>;
}

type SavedAlgorithm = Partial<Pick<Algorithm, "enabled" | "externalName">> & { adaptiveEnabled?: boolean };
interface DirectionalLiveStatus { algorithmVersion: "1" | "2"; state: string; running?: boolean; total?: number; ready?: number; waiting?: number; errors?: number; deferred?: number; targetUnix?: number; lastScanAt?: string; warmupFrames?: { timeframe: string; requiredBars: number; startUnix: number }[]; waitingFrames?: Record<string, number>; readyFrames?: Record<string, number> }
function AlgorithmForm({ algorithm, optimization, onSaved, onActivity, continuousRevision, cleanupRevision, selected, onCleanup, refreshStates }: { algorithm: Algorithm; optimization: OptimizationController; onSaved: (id: string, patch: SavedAlgorithm) => void; onActivity: (id: string, active: boolean) => void; continuousRevision: number; cleanupRevision: number; selected: boolean; onCleanup: () => void; refreshStates: () => void }) {
  const adaptive = supportsAdaptive(algorithm);
  const fixedOnly = !supportsContinuous(algorithm);
  const fixed = supportsFixed(algorithm);
  const [liveMode, setLiveMode] = useState(fixedOnly ? "constant" : "flexible");
  const researchActive = !fixedOnly && selected && liveMode === "flexible";
  const continuous = useContinuousStudy(algorithm.id, continuousRevision, researchActive);
  const profiles = useAdaptiveProfiles(algorithm.id, researchActive, continuousRevision, adaptive);
  const telegram = useTelegramRegistry(selected);
  const displayName = algorithmDisplayName(algorithm);
  const [externalName, setExternalName] = useState(displayName);
  const [nameBusy, setNameBusy] = useState(false);
  const [nameError, setNameError] = useState<string | null>(null);
  const [nameSaved, setNameSaved] = useState(false);
  const [frameStatus, setFrameStatus] = useState<PlatformState<{ directional?: Record<string, DirectionalLiveStatus> }>>({ kind: "loading" });
  const nameRequest = useRef(false);
  const { refresh: refreshOptimization } = optimization;
  const adaptiveSaved = adaptive && profiles.available ? profiles.permission ?? undefined : undefined;
  const continuousActive = isContinuousWorkActive(continuous.process);
  useEffect(() => { onActivity(algorithm.id, continuousActive); }, [algorithm.id, continuousActive, onActivity]);
  useEffect(() => { if (adaptiveSaved !== undefined) onSaved(algorithm.id, { adaptiveEnabled: adaptiveSaved }); }, [adaptiveSaved, algorithm.id, onSaved]);
  useEffect(() => { if (continuous.revision > 0) refreshOptimization(); }, [continuous.revision, refreshOptimization]);
  const geometry = algorithm.fixedVersion && algorithm.geometryDraft;
  const [version, setVersion] = useState(algorithm.fixedVersion ?? "1");
  const schema = version === "2" && geometry ? geometry : algorithm;
  const { fields } = schema;
  const initial = version === algorithm.fixedVersion && algorithm.fixedParams ? algorithm.fixedParams : schema.params;
  const [drafts, setDrafts] = useState<Partial<Record<"1" | "2", Record<string, string>>>>({});
  const params = drafts[version] ?? Object.fromEntries(fields.map(field => [field.key, parameterText(getParameter(initial, field))]));
  useEffect(() => {
    if (algorithm.id !== "triangles_bullish" && algorithm.id !== "triangles_bearish") return;
    if (!selected || liveMode !== "constant") return;
    let cancelled = false;
    const load = () => { void fetchPlatform<{ directional?: Record<string, DirectionalLiveStatus> }>("/v1/live/status").then((result) => { if (!cancelled) setFrameStatus(result); }); };
    load();
    const timer = window.setInterval(load, 5000);
    return () => { cancelled = true; window.clearInterval(timer); };
  }, [algorithm.id, liveMode, selected]);
  const [baseline, setBaseline] = useState(algorithm.params);
  const optimizerAlgorithm = useMemo(() => ({ ...algorithm, params: baseline }), [algorithm, baseline]);
  const { history, dialogs, optimizerTriggerId } = useResearchPanel(algorithm, optimization, selected && liveMode === "flexible", cleanupRevision, optimizerAlgorithm);
  const [enabled, setEnabled] = useState(algorithm.enabled);
  const [analytics, setAnalytics] = useState(() => {
    const saved = algorithm.fixedAnalytics;
    if (!saved) return;
    return {
      direction: algorithm.studyDirections.length === 1 ? algorithm.studyDirections[0] : saved.direction,
      tpPct: String(saved.tpPct ?? ""), slPct: String(saved.slPct ?? ""),
      timeShiftMinutes: String(saved.timeShiftMinutes), priceChangePct: saved.priceChangePct?.toString() ?? null,
    };
  });
  function editAnalytics(patch: Partial<NonNullable<typeof analytics>>) {
    setAnalytics(previous => previous && { ...previous, ...patch });
    setSaved(false);
    setError(null);
  }
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const side = triangleSide(algorithm.id);
  const triangles = side !== undefined || algorithm.id === "triangles" || algorithm.fields.some((field) => field.key === "signalMode" && field.options?.includes("retest"));
  const indicatorParameters = triangles ? groupTriangleParameters(fields, side) : groupIndicatorParameters(fields);
  const directionalStatus = frameStatus.kind === "ready" ? frameStatus.data.directional?.[algorithm.id] : undefined;
  const indicatorKeys = new Set(indicatorParameters.groups.flatMap((group) => group.fields.map((field) => field.key)));
  const general = triangles ? [] : groups;
  const ungrouped = indicatorParameters.ungrouped.filter((field) => !general.some((group) => group.keys.includes(field.key)));
  const fieldGroups = [...general, ...(ungrouped.length ? [{ title: "Другие параметры", keys: ungrouped.map((field) => field.key) }] : [])];
  const renderParameter = (field: Algorithm["fields"][number]) => {
    const props = { field, label: algorithmParameterDisplayLabel(field), value: params[field.key] ?? "",
      onChange: (value: string) => { setDrafts({ ...drafts, [version]: { ...params, [field.key]: value } }); setSaved(false); } };
    if (triangles && field.type === "boolean") return <TriangleFlag key={field.key} {...props} />;
    return <Field key={field.key} label={props.label}>{(control) => <ParameterInput {...control} {...props} numeric />}</Field>;
  };
  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!fixed || liveMode !== "constant") return;
    setError(null);
    setSaved(false);
    let values = initial;
    try { for (const field of fields) values = setParameter(values, field, parseParameter(field, params[field.key] ?? "")); }
    catch (cause) { setError(errorText(cause)); return; }
    setBusy(true);
    try {
      if (analytics && !analytics.timeShiftMinutes.trim()) throw new Error("Укажите сдвиг входа в минутах.");
      const fixedAnalytics = analytics && parseFixedAnalytics(analytics);
      await writePlatform(`/v1/algorithms/${encodeURIComponent(algorithm.id)}`, { params: values, enabled, algorithmVersion: geometry ? version : undefined, fixedAnalytics });
      if (version === "1") setBaseline(values);
      onSaved(algorithm.id, { enabled });
      setSaved(true);
    } catch (cause) { setError(errorText(cause)); }
    finally { setBusy(false); }
  }
  async function saveName() {
    if (!fixed || nameRequest.current) return;
    const name = externalName.trim();
    setNameError(null); setNameSaved(false);
    if ([...name].length < 1 || [...name].length > 120 || /\p{Cc}/u.test(name)) { setNameError("Название: от 1 до 120 символов, без управляющих символов."); return; }
    if (name === displayName) { setExternalName(name); return; }
    nameRequest.current = true;
    setNameBusy(true);
    try {
      // A rename is its own partial update. Never resend stale params/enabled with it.
      await writePlatform(`/v1/algorithms/${encodeURIComponent(algorithm.id)}`, { externalName: name });
      setExternalName(name); onSaved(algorithm.id, { externalName: name }); setNameSaved(true);
    } catch (cause) { setNameError(errorText(cause)); }
    finally { nameRequest.current = false; setNameBusy(false); }
  }
  const liveTabs = [
    { id: "flexible", label: fixedOnly ? "Ручные исследования" : adaptive ? "Live-сканирование с гибкими параметрами" : "Исследования с гибкими параметрами", enabled: adaptiveSaved === true },
    ...(fixed ? [{ id: "constant", label: "Live-сканирование с постоянными параметрами", enabled: algorithm.enabled }] : []),
  ];
  return <><form onSubmit={(event) => { void save(event); }} className="grid min-w-0 gap-4">
    <AlgorithmHeading algorithm={geometry && liveMode === "constant" ? { ...algorithm, version } : algorithm} />
    {fixed && <>
    <Field label="Внешнее название алгоритма" hint="До 120 символов. Сохраняется при потере фокуса. Отдельная пользовательская подпись; служебное имя, ID, версия и старые сетапы не меняются.">{(control) => <Input {...control} maxLength={240} disabled={nameBusy} value={externalName} onChange={(event) => { setExternalName(event.target.value); setNameSaved(false); setNameError(null); }} onBlur={() => { void saveName(); }} onKeyDown={(event) => { if (event.key === "Enter") { event.preventDefault(); event.stopPropagation(); event.currentTarget.blur(); } }} />}</Field>
    {nameBusy && <p role="status" className="text-sm">Сохранение названия…</p>}
    {nameError && <Alert variant="destructive" role="alert">{nameError}</Alert>}
    {nameSaved && <p role="status" className="text-sm">Название алгоритма сохранено.</p>}
    </>}
    <AlgorithmTelegram state={telegram} algorithmId={algorithm.id} />
    <Tabs value={liveMode} onValueChange={setLiveMode} className="grid min-w-0 gap-4">
    <TabsList aria-label={`Режим live · ${displayName}`} className="h-auto w-full min-w-0 justify-start gap-0 rounded-none border-0 border-b bg-transparent p-0 sm:w-fit sm:justify-center-safe sm:justify-self-center">
      {liveTabs.map((tab) => <TabsTrigger key={tab.id} value={tab.id} aria-label={tab.label}
        aria-describedby={tab.enabled ? `${optimizerTriggerId}-status-${tab.id}` : undefined}
        className="h-auto gap-2 rounded-none border-b-2 border-transparent px-4 py-3 focus-visible:ring-inset data-[state=active]:border-primary data-[state=active]:bg-transparent data-[state=active]:text-primary data-[state=active]:shadow-none">
        {tab.label}{tab.enabled && <><StatusDot active data-slot="tabs-status-dot" /><span id={`${optimizerTriggerId}-status-${tab.id}`} className="sr-only">Live-сканирование включено</span></>}
      </TabsTrigger>)}
    </TabsList>
    {fixed && <TabsContent value="constant" forceMount hidden={liveMode !== "constant"} className="mt-0 min-w-0">
    <section className="grid min-w-0 gap-4">
    <div className="flex items-center justify-center gap-2 text-center"><h4 className="font-semibold">Live-сканирование с постоянными параметрами</h4>
    <InfoNote>{triangles ? "Выберите формы и условия отбора фигур. Параметры можно сохранить и при выключенном сканировании. " : algorithm.id === "resistance_short" ? "Сопротивления и медвежья дивергенция рассчитываются сервером. Направление алгоритма фиксировано: SHORT. " : "Порог цены задаётся в процентах — рост или падение, зависит от алгоритма; окно в минутах. Множитель объёма 3 означает 3× (300% базового объёма). "}{geometry && version === "2" ? "Для истории v2 параметры задаются отдельно." : "Изменения общие для live и новых исторических запусков; завершённые запуски сохраняют свой снимок параметров."}</InfoNote></div>
    {geometry && <Field label="Версия треугольников" hint="При сохранении выбранная версия и её параметры заменят текущие настройки постоянного сканирования.">
      {control => <Select {...control} value={version} disabled={busy} onChange={event => {
        setVersion(event.target.value === "2" ? "2" : "1"); setSaved(false); setError(null);
      }}><option value="1">v1</option><option value="2">v2 · Геометрия</option></Select>}
    </Field>}
    {triangles ? <TriangleCheckbox label="Включён для live-сканирования" hint="После сохранения искать фигуры на новых закрытых свечах." checked={enabled} onChange={(next) => { setEnabled(next); setSaved(false); }} />
      : <label className="flex items-center gap-2 text-sm"><Checkbox checked={enabled} onCheckedChange={(checked) => { setEnabled(checked === true); setSaved(false); }} />Включён для live-сканирования</label>}
    {directionalStatus && <div className="grid gap-1 rounded-lg border border-input p-3 text-sm">
      <p className="font-medium">Статус bounded-прогрева · активная версия v{directionalStatus.algorithmVersion}</p>
      <p>{directionalStatus.state === "warming" ? "Прогревается" : directionalStatus.state === "ready" ? "Готов" : directionalStatus.state === "lagging" ? "Отстаёт" : directionalStatus.state === "error" ? "Ошибка" : "Ожидает включения"} · готовы {directionalStatus.ready ?? 0} из {directionalStatus.total ?? 0} · ожидают {directionalStatus.waiting ?? 0} · ошибок {directionalStatus.errors ?? 0}</p>
      {directionalStatus.algorithmVersion !== version && <p className="text-muted-foreground">Статус относится к активной v{directionalStatus.algorithmVersion}; сейчас для редактирования выбрана v{version}.</p>}
      {directionalStatus.warmupFrames?.length ? <p className="text-muted-foreground">Требуется: {directionalStatus.warmupFrames.map((frame) => `${frame.timeframe} — ${frame.requiredBars} свечей`).join("; ")}.</p> : null}
      {directionalStatus.waitingFrames && Object.keys(directionalStatus.waitingFrames).length ? <p className="text-muted-foreground">Ожидают по ТФ: {Object.entries(directionalStatus.waitingFrames).map(([timeframe, count]) => `${timeframe} — ${count}`).join(", ")}.</p> : null}
      {directionalStatus.readyFrames && Object.keys(directionalStatus.readyFrames).length ? <p className="text-muted-foreground">Готовы по ТФ: {Object.entries(directionalStatus.readyFrames).map(([timeframe, count]) => `${timeframe} — ${count}`).join(", ")}.</p> : null}
      {directionalStatus.lastScanAt ? <p className="text-muted-foreground">Последний проход: {formatIsoDateTime(directionalStatus.lastScanAt)}</p> : null}
    </div>}
    {fieldGroups.filter((group) => fields.some((field) => group.keys.includes(field.key))).map((group) => <fieldset key={group.title} className="grid gap-3 sm:grid-cols-2">
      <legend className="mb-2 font-medium">{group.title}</legend>
      {fields.filter((field) => !indicatorKeys.has(field.key) && group.keys.includes(field.key)).map(renderParameter)}
    </fieldset>)}
    {indicatorParameters.groups.map((group) => <section key={group.id} role="group" aria-label={`Настройки индикатора ${group.title}`} className="grid min-w-0 gap-3 rounded-lg border border-input p-3">
      <h4 className="font-semibold">{group.title}</h4>
      <div className="grid gap-3 sm:grid-cols-2">{group.fields.map(renderParameter)}</div>
    </section>)}
    {analytics && <fieldset disabled={busy} className="grid min-w-0 gap-3 rounded-lg border border-input p-3">
      <legend className="px-1 font-semibold">Аналитика постоянного live</legend>
      <p className="text-sm text-muted-foreground">Для новых сетапов. Заполните TP и SL вместе или оставьте оба поля пустыми для публикации без расчётного плана. Исследования и прошлые сетапы не изменятся.</p>
      <div className="grid min-w-0 gap-3 sm:grid-cols-2">
        {algorithm.studyDirections.length === 1 ? <p className="text-sm">Направление сделки: <strong>{analytics.direction.toUpperCase()}</strong></p> :
          <Field label="Направление сделки">{control => <Select {...control} value={analytics.direction} onChange={event => {
            const direction = algorithm.studyDirections.find(side => side === event.target.value);
            if (direction) editAnalytics({ direction });
          }}>{algorithm.studyDirections.map(side => <option key={side} value={side}>{side.toUpperCase()}</option>)}</Select>}</Field>}
        <Field label="Сдвиг входа, мин" hint="От 0 до 43 200 минут после сигнала.">{control => <Input {...control} type="number" step="any" value={analytics.timeShiftMinutes} onChange={event => editAnalytics({ timeShiftMinutes: event.target.value })} />}</Field>
        {(["tpPct", "slPct"] as const).map(key => <Field key={key} label={key === "tpPct" ? "TP, %" : "SL, %"} hint="Больше 0 и не более 100%.">{control => <Input {...control} type="number" step="any" value={analytics[key]} onChange={event => editAnalytics({ [key]: event.target.value })} />}</Field>)}
      </div>
      <label className="flex items-center gap-2 text-sm"><Checkbox disabled={busy} checked={analytics.priceChangePct !== null} onCheckedChange={checked => editAnalytics({ priceChangePct: checked === true ? "0" : null })} />Учитывать смещение цены</label>
      {analytics.priceChangePct !== null && <Field label="Смещение цены, %" hint={`От −100 до 1000%. В момент входа цена должна быть ${analytics.direction === "short" ? "не ниже цены сигнала плюс указанный процент (SHORT)" : "не выше цены сигнала минус указанный процент (LONG)"}. Отрицательное значение допускает движение в обратную сторону. При 0% сравнение с ценой сигнала включено.`}>{control => <Input {...control} type="number" step="any" value={analytics.priceChangePct ?? ""} onChange={event => editAnalytics({ priceChangePct: event.target.value })} />}</Field>}
    </fieldset>}
    {error && <Alert variant="destructive" role="alert">{error}</Alert>}
    {saved && <Alert variant="success" role="status">Настройки алгоритма сохранены.</Alert>}
    <div><Button disabled={busy} type="submit">{busy ? "Сохранение…" : "Сохранить алгоритм"}</Button></div>
    </section></TabsContent>}
    <TabsContent value="flexible" forceMount hidden={liveMode !== "flexible"} className="mt-0 grid min-w-0 gap-4">
    {triangles && algorithm.version === "1" && algorithm.geometryDraft?.version === "2" &&
      <OptimizationDraftButton algorithm={{ ...algorithm, ...algorithm.geometryDraft }} controller={optimization} label="Настроить геометрию v2 · ручное исследование" />}
    {!fixedOnly && <><section aria-labelledby={`${optimizerTriggerId}-flexible`} className="grid min-w-0 gap-3">
      <div className="flex items-center justify-center gap-2 text-center"><h4 id={`${optimizerTriggerId}-flexible`} className="min-w-0 font-semibold">{liveTabs[0]!.label}</h4>
        <InfoNote label="О самостоятельных адаптивных профилях">Профиль появляется только после полного принятого исследования. Stop/Play каждой строки не управляет исследованием. Research Stop и изменение очереди сохраняют профили, их рекомендации и историю. Кандидат инициализируется независимо, без повторной проверки исторического результата. Дата профиля — изменение состояния, не дата исследования.</InfoNote></div>
      {adaptive ? <AdaptiveLive controller={profiles} /> : <p role="status" className="text-sm">Адаптивный live недоступен.</p>}
      <Separator />
      <AdaptiveProfiles algorithm={optimizerAlgorithm} controller={profiles} telegramChannels={inheritedChannels(telegram.data, algorithm.id)} />
    </section>
    <Separator />
    <ContinuousResearch controller={continuous}>
      <ContinuousControls algorithm={optimizerAlgorithm} controller={continuous}>
        {selected && <ContinuousHistoryCleanup disabled={optimization.creating || optimization.cancelling !== null || optimization.deleting !== null} onRefreshStates={refreshStates} onDeleted={onCleanup} />}
      </ContinuousControls>
    </ContinuousResearch>
    <Separator /></>}
    {history}
    </TabsContent>
    </Tabs>
  </form>
    {dialogs}
  </>;
}

function ManualResearch({ algorithm, optimization, selected }: { algorithm: Algorithm; optimization: OptimizationController; selected: boolean }) {
  const { history, dialogs } = useResearchPanel(algorithm, optimization, selected);
  return <div className="grid min-w-0 gap-4"><AlgorithmHeading algorithm={algorithm} />{history}{dialogs}</div>;
}

// Keep dialog submissions outside the live settings form, with focus targets inside its history.
function useResearchPanel(algorithm: Algorithm, optimization: OptimizationController, active: boolean, cleanupRevision = 0, optimizerAlgorithm = algorithm) {
  const displayName = algorithmDisplayName(algorithm);
  const [optimizationOpen, setOptimizationOpen] = useState(false);
  const [optimizationIntent, setOptimizationIntent] = useState(0);
  const [historySelection, setHistorySelection] = useState<{ id: number; open: boolean; triggerId: string; continuous: boolean; cleanupRevision: number } | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<(OptimizationStudyAction & { cleanupRevision: number }) | null>(null);
  const selectedHistory = historySelection?.continuous && historySelection.cleanupRevision !== cleanupRevision ? null : historySelection;
  const selectedDeleteTarget = deleteTarget?.origin === "continuous" && deleteTarget.cleanupRevision !== cleanupRevision ? null : deleteTarget;
  const optimizerTriggerId = useId();
  const historyRegionId = useId();
  const requestDelete = (study: OptimizationStudyAction) => {
    optimization.clearError(); setDeleteTarget({ id: study.id, status: study.status, ...(study.origin ? { origin: study.origin } : {}), cleanupRevision });
  };
  const selectHistory = (id: number, triggerId: string, continuous: boolean) => {
    setOptimizationOpen(false); setHistorySelection({ id, open: true, triggerId, continuous, cleanupRevision });
  };
  const history = <section aria-labelledby={`${optimizerTriggerId}-optimizations`} className="grid min-w-0 gap-4">
    <h4 id={`${optimizerTriggerId}-optimizations`} className="text-center font-semibold">Список проведённых исследований</h4>
    {optimization.error && <Alert variant="destructive" role="alert">{optimization.error}<Button type="button" variant="outline" onClick={optimization.refresh}>Обновить статус оптимизации</Button></Alert>}
    <OptimizationHistory id={historyRegionId} algorithmId={algorithm.id} algorithmName={displayName} actualRefreshSupported={algorithm.manualOnly ? null : algorithm.actualRefreshSupported ?? true} controller={optimization} active={active && selectedHistory?.open !== true && selectedDeleteTarget === null} onSelect={selectHistory} onDelete={requestDelete} actions={<div className="flex flex-wrap gap-2">
      <Button id={optimizerTriggerId} type="button" variant="outline" aria-label={`Запустить новое исследование ${displayName}`} onClick={() => { setHistorySelection((previous) => previous ? { ...previous, open: false } : null); setOptimizationIntent((value) => value + 1); setOptimizationOpen(true); }}>Запустить новое исследование</Button>
    </div>} />
    </section>;
  const dialogs = <>
    <AlgorithmOptimizer key={optimizationIntent} createNew algorithm={optimizerAlgorithm} controller={optimization} open={optimizationOpen} onOpenChange={setOptimizationOpen} returnFocusId={optimizerTriggerId} onDelete={requestDelete} />
    <OptimizationStudyDialog id={selectedHistory?.id} algorithm={algorithm} controller={optimization} open={selectedHistory?.open === true} onOpenChange={(open) => setHistorySelection((previous) => previous ? { ...previous, open } : null)} returnFocusId={selectedHistory?.triggerId ?? historyRegionId} fallbackFocusId={historyRegionId} onDelete={requestDelete} />
    <OptimizationDeleteDialog target={selectedDeleteTarget} controller={optimization} fallbackFocusId={historyRegionId} onClose={() => setDeleteTarget(null)} onDeleted={(id) => {
      if (historySelection?.id === id) setHistorySelection(null);
      if (optimization.byAlgorithm[algorithm.id]?.id === id) setOptimizationOpen(false);
      setDeleteTarget(null);
    }} />
  </>;
  return { history, dialogs, optimizerTriggerId };
}

function hasEnabledLiveMode(algorithm: Pick<Algorithm, "enabled"> & { adaptiveEnabled?: boolean }): boolean {
  return algorithm.enabled || algorithm.adaptiveEnabled === true;
}

function catalogOnly(algorithm: Algorithm) {
  return algorithm.manualOnly === true && algorithm.manualSupported === false;
}

function supportsAdaptive(algorithm: Algorithm) {
  return !algorithm.manualOnly && (algorithm.liveSupport?.adaptive ?? true);
}

function supportsFixed(algorithm: Algorithm) {
  return algorithm.liveSupport?.fixed ?? !algorithm.manualOnly;
}

function supportsContinuous(algorithm: Algorithm) {
  return supportsAdaptive(algorithm) || (!algorithm.manualOnly && algorithm.continuousSupported === true);
}

function researchOnly(algorithm: Algorithm) {
  return !supportsContinuous(algorithm) && !supportsFixed(algorithm);
}

function AlgorithmForms({ algorithms }: { algorithms: Algorithm[] }) {
  // One boolean per registered algorithm; hidden panels remain mounted and report their own work.
  const [continuousActivity, setContinuousActivity] = useState<Record<string, boolean>>({});
  const onActivity = useCallback((id: string, active: boolean) => setContinuousActivity((previous) => (previous[id] ?? false) === active ? previous : { ...previous, [id]: active }), []);
  const supported = algorithms.filter((algorithm) => !catalogOnly(algorithm));
  const optimization = useOptimizationStudies(supported.map((algorithm) => algorithm.id), supported.some((algorithm) => continuousActivity[algorithm.id]));
  const [continuousRevision, setContinuousRevision] = useState(0);
  const [cleanupRevision, setCleanupRevision] = useState(0);
  const [selected, setSelected] = useState(algorithms[0]?.id ?? "");
  const [saved, setSaved] = useState<Record<string, SavedAlgorithm>>({});
  const onSaved = useCallback((id: string, patch: SavedAlgorithm) => setSaved((previous) => ({ ...previous, [id]: { ...previous[id], ...patch } })), []);
  // Keep metadata identity stable during refresh: open forms must not restore their draft over local edits.
  const displayAlgorithms = useMemo(() => algorithms.map((algorithm) => researchOnly(algorithm) ? algorithm : ({ ...algorithm, enabled: saved[algorithm.id]?.enabled ?? algorithm.enabled, externalName: saved[algorithm.id]?.externalName ?? algorithmDisplayName(algorithm) })), [algorithms, saved]);
  const refreshStates = () => { optimization.refresh(); setContinuousRevision((value) => value + 1); };
  const items = algorithms.map((algorithm) => ({ id: algorithm.id, label: saved[algorithm.id]?.externalName ?? algorithmDisplayName(algorithm),
    ...(!researchOnly(algorithm) && hasEnabledLiveMode({ enabled: supportsFixed(algorithm) && (saved[algorithm.id]?.enabled ?? algorithm.enabled), adaptiveEnabled: saved[algorithm.id]?.adaptiveEnabled ?? false }) ? { status: "Live-сканирование включено" } : {}),
  }));
  return <>
    <PageSidebar label="Алгоритмы" items={items} value={selected} onValueChange={setSelected}>
    {displayAlgorithms.map((algorithm) => <PageSidebarPanel key={algorithm.id} value={algorithm.id}>
      {catalogOnly(algorithm) ? <section className="grid gap-3 text-center">
        <h3 className="text-lg font-semibold">{algorithmDisplayName(algorithm)} · {algorithm.version}</h3>
        <p>{algorithm.description}</p>
        {algorithm.draftSupported && <OptimizationDraftButton algorithm={algorithm} />}
        <p className="text-sm text-muted-foreground">Запуск исследования пока недоступен.</p>
      </section> : researchOnly(algorithm) ? <ManualResearch algorithm={algorithm} optimization={optimization} selected={selected === algorithm.id} />
        : <AlgorithmForm algorithm={algorithm} optimization={optimization} onSaved={onSaved} onActivity={onActivity} continuousRevision={continuousRevision} cleanupRevision={cleanupRevision} selected={selected === algorithm.id} refreshStates={refreshStates} onCleanup={() => { refreshStates(); setCleanupRevision((value) => value + 1); }} />}
    </PageSidebarPanel>)}
    {algorithms.length === 0 && <p className="text-sm text-muted-foreground">Алгоритмов пока нет.</p>}
  </PageSidebar></>;
}

export function AlgorithmSettings() {
  const [state, setState] = useState<PlatformState<{ algorithms: Algorithm[] }>>({ kind: "loading" });
  useEffect(() => {
    let cancelled = false;
    void fetchPlatform<{ algorithms: Algorithm[] }>("/v1/algorithms?scope=manual").then((result) => { if (!cancelled) setState(result); });
    return () => { cancelled = true; };
  }, []);
  return <div className="grid gap-4">
    {state.kind === "loading" && <p className="text-sm text-muted-foreground">Загрузка алгоритмов…</p>}
    {state.kind === "unreachable" && <Alert variant="destructive" role="alert">Алгоритмы недоступны ({state.detail})</Alert>}
    {state.kind === "ready" && <AlgorithmForms algorithms={state.data.algorithms} />}
  </div>;
}
