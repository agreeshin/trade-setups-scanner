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
import type { OptimizationStudyAction, OptimizationStudySummary } from "../lib/optimization-api";
import { isContinuousWorkActive } from "../lib/continuous-api";
import { algorithmDisplayName, errorText, parseFixedAnalytics, writePlatform, type Algorithm } from "./platform-controls";
import { AlgorithmOptimizer, OptimizationDraftButton, OptimizationStudyDialog } from "./algorithm-optimizer";
import { OptimizationDeleteDialog, OptimizationHistory } from "./optimization-history";
import { useOptimizationStudies, type OptimizationController } from "./use-optimization-studies";
import { useContinuousStudy } from "./use-continuous-study";
import { useAdaptiveProfiles } from "./use-adaptive-profiles";
import { FixedProfiles } from "./fixed-profiles";
import { useToast } from "../components/ui/toast";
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
import { TriangleLatency, type DirectionalLiveStatus } from "./triangle-latency";
function AlgorithmForm({ algorithm, optimization, onSaved, onActivity, continuousRevision, cleanupRevision, selected, onCleanup, refreshStates }: { algorithm: Algorithm; optimization: OptimizationController; onSaved: (id: string, patch: SavedAlgorithm) => void; onActivity: (id: string, active: boolean) => void; continuousRevision: number; cleanupRevision: number; selected: boolean; onCleanup: () => void; refreshStates: () => void }) {
  const adaptive = supportsAdaptive(algorithm);
  const fixedOnly = !supportsContinuous(algorithm);
  const fixed = supportsFixed(algorithm);
  const [liveMode, setLiveMode] = useState(fixedOnly ? "constant" : "flexible");
  const researchActive = !fixedOnly && selected && liveMode === "flexible";
  const continuous = useContinuousStudy(algorithm.id, continuousRevision, researchActive);
  const profiles = useAdaptiveProfiles(algorithm.id, researchActive, continuousRevision, adaptive);
  const toast = useToast();
  const createProfile = useCallback(async (study: OptimizationStudySummary) => {
    try {
      await profiles.createManual(study.id);
      toast.push("success", `Профиль из исследования #${study.id} добавлен.`);
    } catch (cause) {
      toast.push("error", errorText(cause));
    }
  }, [profiles, toast]);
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
  const { history, dialogs, optimizerTriggerId } = useResearchPanel(algorithm, optimization, selected && liveMode === "flexible", cleanupRevision, optimizerAlgorithm, createProfile, profiles.creatingManual);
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
    <FixedProfiles algorithm={algorithm} selected={selected && liveMode === "constant"} onSaved={() => { onSaved(algorithm.id, { enabled: true }); refreshStates(); }} />
    </TabsContent>}}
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
function useResearchPanel(algorithm: Algorithm, optimization: OptimizationController, active: boolean, cleanupRevision = 0, optimizerAlgorithm = algorithm, onCreateProfile?: (study: OptimizationStudySummary) => void, creatingProfile?: boolean) {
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
    <OptimizationHistory id={historyRegionId} algorithmId={algorithm.id} algorithmName={displayName} actualRefreshSupported={algorithm.manualOnly ? null : algorithm.actualRefreshSupported ?? true} controller={optimization} active={active && selectedHistory?.open !== true && selectedDeleteTarget === null} onSelect={selectHistory} onDelete={requestDelete} onCreateProfile={onCreateProfile} creatingProfile={creatingProfile} actions={<div className="flex flex-wrap gap-2">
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
