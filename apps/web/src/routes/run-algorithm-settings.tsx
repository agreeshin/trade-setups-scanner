import { useEffect, useState, type FormEvent } from "react";
import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { Select } from "../components/ui/select";
import { parseParameter, setParameter, type AlgorithmParams } from "../lib/algorithm-parameters";
import { listFixedProfiles, type FixedProfile } from "../lib/profiles-api";
import { AlgorithmParamFields, AnalyticsFields, defaultAnalytics, paramsDraft, versionDefaults, versionFields, type AnalyticsDraft } from "./algorithm-settings-fields";
import { algorithmDisplayName, errorText, type Algorithm } from "./platform-controls";

/** Per-algorithm historical run settings persisted in user preferences (`settings/ui`). */
export interface RunAlgorithmSettings {
  version: string;
  params: Record<string, string>;
  analytics: AnalyticsDraft;
  /** Откуда взялся список параметров: профиль, стандартные настройки или ручной ввод. */
  source?: string;
}
export type SavedRunAlgorithmSettings = Record<string, RunAlgorithmSettings>;
export const RUN_ALGORITHM_SETTINGS_KEY = "replayAlgorithms";

export function defaultRunSettings(algorithm: Algorithm): RunAlgorithmSettings {
  const version = algorithm.version;
  return { version, params: paramsDraft(versionDefaults(algorithm, version), versionFields(algorithm, version)), analytics: defaultAnalytics(algorithm, algorithm.fixedAnalytics), source: "стандартных настроек алгоритма" };
}

/** Typed request parameters: version defaults overlaid with every edited field. */
export function materializeRunParams(algorithm: Algorithm, settings: RunAlgorithmSettings): AlgorithmParams {
  let values = versionDefaults(algorithm, settings.version);
  for (const field of versionFields(algorithm, settings.version)) values = setParameter(values, field, parseParameter(field, settings.params[field.key] ?? ""));
  return values;
}

export function parseRunSettings(value: unknown): SavedRunAlgorithmSettings {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return {};
  const result: SavedRunAlgorithmSettings = {};
  for (const [id, entry] of Object.entries(value as Record<string, unknown>)) {
    if (entry === null || typeof entry !== "object") continue;
    const { version, params, analytics, source } = entry as Partial<RunAlgorithmSettings>;
    if (typeof version !== "string" || !version || params === null || typeof params !== "object" || Array.isArray(params)) continue;
    if (!Object.values(params).every((item) => typeof item === "string")) continue;
    if (source !== undefined && (typeof source !== "string" || source.length === 0 || source.length > 200)) continue;
    if (analytics === null || typeof analytics !== "object"
      || (analytics.direction !== "long" && analytics.direction !== "short")
      || typeof analytics.tpPct !== "string" || typeof analytics.slPct !== "string" || typeof analytics.timeShiftMinutes !== "string"
      || (analytics.priceChangePct !== null && typeof analytics.priceChangePct !== "string")) continue;
    result[id] = { version, params: { ...params }, analytics, ...(source !== undefined ? { source } : {}) };
  }
  return result;
}

export function describeRunSettings(_algorithm: Algorithm, settings: RunAlgorithmSettings): string {
  return `На основе ${settings.source ?? "стандартных настроек алгоритма"}`;
}

export function RunAlgorithmSettingsDialog({ algorithm, settings, saving, error, onChange, onClose, onSave }: {
  algorithm: Algorithm; settings: RunAlgorithmSettings; saving: boolean; error: string | null;
  onChange: (next: RunAlgorithmSettings) => void; onClose: () => void; onSave: () => void;
}) {
  // The profile picker is a one-shot value source: it is never persisted and resets on every open.
  const [profiles, setProfiles] = useState<FixedProfile[] | null>(null);
  const [pick, setPick] = useState("");
  const [loadError, setLoadError] = useState<string | null>(null);
  useEffect(() => {
    // Mounted per opening: `pick` starts empty and nothing about it is persisted.
    const controller = new AbortController();
    void listFixedProfiles(algorithm.id, controller.signal).then((result) => {
      if (!controller.signal.aborted) setProfiles(result.profiles);
    }, (cause) => { if (!controller.signal.aborted) setLoadError(errorText(cause)); });
    return () => controller.abort();
  }, [algorithm.id]);
  function applyProfile(id: string) {
    setPick(id);
    const profile = profiles?.find((item) => String(item.id) === id);
    if (!profile) return;
    onChange({
      version: profile.algorithmVersion,
      params: paramsDraft(profile.params, versionFields(algorithm, profile.algorithmVersion)),
      analytics: defaultAnalytics(algorithm, profile.fixedAnalytics),
      source: `профиля «${profile.label ?? `Профиль ${profile.id}`}»`,
    });
  }
  function editVersion(next: string) {
    onChange({ ...settings, version: next, params: paramsDraft(versionDefaults(algorithm, next), versionFields(algorithm, next)), source: "ручных настроек" });
  }
  function submit(event: FormEvent<HTMLFormElement>) { event.preventDefault(); event.stopPropagation(); onSave(); }
  return <Dialog open onOpenChange={(next) => { if (!next && !saving) onClose(); }}>
    <DialogContent className="max-w-3xl">
      <DialogHeader>
        <DialogTitle>Настройки запуска · {algorithmDisplayName(algorithm)}</DialogTitle>
        <DialogDescription>Параметры алгоритма, версия и аналитика этого исторического запуска. Профиль постоянного live подставляет свои значения в поля, но сам выбор не сохраняется. Изменённые значения сохраняются по алгоритму при «Запустить» и при явном сохранении.</DialogDescription>
      </DialogHeader>
      <form onSubmit={submit} className="grid gap-4">
        <Field label="Профиль постоянного live" hint="Подставляет параметры сохранённого профиля этого алгоритма, включая остановленные.">
          {control => <Select {...control} value={pick} disabled={saving} onChange={(event) => applyProfile(event.target.value)}>
            <option value="">{profiles === null ? "Загрузка профилей…" : "— не выбрано —"}</option>
            {profiles?.map((profile) => <option key={profile.id} value={String(profile.id)}>{profile.label ?? `Профиль ${profile.id}`}{profile.enabled ? "" : " · остановлен"}</option>)}
          </Select>}
        </Field>
        {loadError && <Alert variant="warning" role="status">Профили постоянного live недоступны ({loadError}).</Alert>}
        {algorithm.geometryDraft
          ? <Field label="Версия алгоритма" hint="Для треугольников доступны V1 и V2.">{control => <Select {...control} value={settings.version} disabled={saving} onChange={(event) => editVersion(event.target.value)}>
            <option value="1">V1</option>
            <option value="2">V2 · Геометрия</option>
          </Select>}</Field>
          : <p className="text-sm">Версия алгоритма: <strong>{settings.version}</strong></p>}
        <AlgorithmParamFields algorithm={algorithm} fields={versionFields(algorithm, settings.version)} params={settings.params}
          onChange={(key, value) => onChange({ ...settings, params: { ...settings.params, [key]: value }, source: "ручных настроек" })} />
        <AnalyticsFields legend="Аналитика запуска" algorithm={algorithm} analytics={settings.analytics} disabled={saving}
          onChange={(patch) => onChange({ ...settings, analytics: { ...settings.analytics, ...patch }, source: "ручных настроек" })} />
        {error && <Alert variant="destructive" role="alert">{error}</Alert>}
        <div className="flex justify-end gap-2">
          <Button type="button" variant="outline" disabled={saving} onClick={onClose}>Закрыть без сохранения</Button>
          <Button type="submit" disabled={saving || profiles === null}>{saving ? "Сохранение…" : "Сохранить"}</Button>
        </div>
      </form>
    </DialogContent>
  </Dialog>;
}
