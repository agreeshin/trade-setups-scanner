import type { FieldControlProps } from "./ui/field";
import { Checkbox } from "./ui/checkbox";
import { InfoNote } from "./ui/info-note";
import { signalModeHints, triangleHints } from "../lib/triangle-parameter-groups";
import { Input } from "./ui/input";
import { Select } from "./ui/select";
import { Button } from "./ui/button";
import { ArrowDown, ArrowUp, X } from "lucide-react";
import { parameterChoicesText, type ParameterField } from "../lib/algorithm-parameters";

function arrayValue(raw: string): unknown[] | null {
  try { const value: unknown = JSON.parse(raw); return Array.isArray(value) ? value : null; } catch { return null; }
}

export function TriangleCheckbox({ label, hint, checked, onChange }: {
  label: string; hint: string; checked: boolean; onChange: (checked: boolean) => void;
}) {
  return <div className="flex min-w-0 items-center gap-1 text-sm">
    <label className="flex min-w-0 items-center gap-2"><Checkbox type="button" checked={checked} onCheckedChange={(next) => onChange(next === true)} />{label}</label>
    <InfoNote label={`Пояснение: ${label}`}>{hint}</InfoNote>
  </div>;
}

export function TriangleFlag({ field, label, value, onChange, hint }: {
  field: ParameterField; label: string; value: string; onChange: (value: string) => void; hint?: string | undefined;
}) {
  return <TriangleCheckbox label={label} hint={hint ?? triangleHints[field.key as keyof typeof triangleHints] ?? field.label}
    checked={value === "true"} onChange={(checked) => onChange(String(checked))} />;
}

export function ParameterInput({ field, value, onChange, label, numeric = false, ...control }: Partial<FieldControlProps> & {
  field: ParameterField; value: string; onChange: (value: string) => void; label: string; numeric?: boolean;
}) {
  if (field.type === "enum") return <Select {...control} aria-label={label} value={value} onChange={(event) => onChange(event.target.value)}>
    {field.options?.map((option, index) => typeof option === "string" && <option key={option} value={option}>{field.optionLabels?.[index] ?? option}</option>)}
  </Select>;
  if (field.type === "timeframe_list") {
    const selected = (arrayValue(value) ?? []).filter((item): item is string => typeof item === "string");
    const move = (index: number, offset: number) => {
      const next = selected.slice();
      next.splice(index + offset, 0, ...next.splice(index, 1));
      onChange(JSON.stringify(next));
    };
    return <div {...control} role="group" aria-label={label} className="grid min-w-0 gap-2">
      <ol aria-label="Приоритет таймфреймов" aria-live="polite" className="grid gap-1">
        {selected.map((tf, index) => <li key={tf} className="flex flex-wrap items-center gap-1">
          <span className="mr-auto font-medium tabular-nums">{index + 1}. {tf}</span>
          <Button type="button" size="icon" variant="outline" aria-label={`${label}: ${tf} выше`} disabled={index === 0} onClick={() => move(index, -1)}><ArrowUp aria-hidden size={16} /></Button>
          <Button type="button" size="icon" variant="outline" aria-label={`${label}: ${tf} ниже`} disabled={index === selected.length - 1} onClick={() => move(index, 1)}><ArrowDown aria-hidden size={16} /></Button>
          <Button type="button" size="icon" variant="ghost" aria-label={`${label}: удалить ${tf}`} disabled={selected.length <= (field.minItems ?? 1)} onClick={() => onChange(JSON.stringify(selected.filter((item) => item !== tf)))}><X aria-hidden size={16} /></Button>
        </li>)}
      </ol>
      <div className="flex flex-wrap gap-1">
        {field.options?.map((tf) => typeof tf === "string" && !selected.includes(tf) && <Button key={tf} type="button" size="sm" variant="outline"
          aria-label={`${label}: добавить ${tf}`} disabled={selected.length >= (field.maxItems ?? Infinity)} onClick={() => onChange(JSON.stringify([...selected, tf]))}>+ {tf}</Button>)}
      </div>
    </div>;
  }
  if (field.type === "boolean") return <Select {...control} aria-label={label} value={value} onChange={(event) => onChange(event.target.value)}>
    {(field.options ?? [true, false]).filter((option) => typeof option === "boolean").map((option) => <option key={String(option)} value={String(option)}>{option ? "Включена" : "Выключена"}</option>)}
  </Select>;
  if (field.type === "timeframe_set") {
    const selected = arrayValue(value) ?? [];
    return <div {...control} role="group" aria-label={label} className="flex flex-wrap gap-3">
      {field.options?.filter((option): option is string => typeof option === "string").map((option) => <label key={option} className="flex items-center gap-2 text-sm">
        <Checkbox aria-label={`${label}: ${option}`} checked={selected.includes(option)} onCheckedChange={(checked) => onChange(JSON.stringify(checked === true ? [...selected, option] : selected.filter((item) => item !== option)))} />{option}
      </label>)}
    </div>;
  }
  return <Input {...control} aria-label={label} maxLength={128} type={numeric ? "number" : "text"} required={numeric}
    {...(numeric ? { min: field.min, max: field.max, step: field.step ?? (field.type === "integer" ? 1 : "any") } : {})}
    value={value} onChange={(event) => onChange(event.target.value)} />;
}

export function EnumChoices({ field, value, onChange, label, ...control }: FieldControlProps & {
  field: ParameterField; value: string; onChange: (value: string) => void; label: string;
}) {
  const selected = value.split(",").map((item) => item.trim()).filter(Boolean);
  return <div {...control} role="group" aria-label={label} className="grid min-w-0 gap-2">
    {field.options?.map((option, index) => {
      if (typeof option !== "string") return null;
      const title = field.optionLabels?.[index] ?? option;
      const hint = field.key === "signalMode" ? signalModeHints[option] : undefined;
      return <div key={option} className="flex items-center gap-1">
        <label className="flex items-center gap-2 text-sm">
          <Checkbox type="button" checked={selected.includes(option)} disabled={!selected.includes(option) && selected.length >= (field.optimization?.maxChoices ?? 256)}
            onCheckedChange={(checked) => onChange(parameterChoicesText(field, checked === true ? [...selected, option] : selected.filter((item) => item !== option)))} />
          {title}
        </label>
        {hint && <InfoNote label={`Пояснение: ${title}`}>{hint}</InfoNote>}
      </div>;
    })}
  </div>;
}

/** Each list or set is a single search choice. */
export function TimeframeChoices({ field, value, onChange, label, ...control }: FieldControlProps & {
  field: ParameterField; value: string; onChange: (value: string) => void; label: string;
}) {
  const choices = arrayValue(value);
  const limit = field.optimization?.maxChoices ?? 256;
  if (!choices || choices.length > limit || choices.some((item) => !Array.isArray(item))) return <Input {...control} aria-label={label} maxLength={8192} value={value} onChange={(event) => onChange(event.target.value)} />;
  return <div {...control} role="group" aria-label={label} className="grid min-w-0 gap-3">
    {choices.map((choice, index) => <div key={index} className="grid min-w-0 gap-2 rounded-md border border-input p-3">
      {field.type === "timeframe_list" && <span className="text-sm font-medium">Вариант {index + 1}</span>}
      <ParameterInput field={field} label={`${label}, набор ${index + 1}`} value={JSON.stringify(choice)} onChange={(next) => onChange(JSON.stringify(choices.map((item, offset) => offset === index ? JSON.parse(next) as unknown : item)))} />
      <div><Button type="button" variant="outline" disabled={choices.length <= 1} aria-label={`Удалить: ${label}, набор ${index + 1}`} onClick={() => onChange(JSON.stringify(choices.filter((_, offset) => offset !== index)))}>Удалить набор</Button></div>
    </div>)}
    <div><Button type="button" variant="outline" disabled={choices.length >= limit} aria-label={`Добавить: ${label}`} onClick={() => onChange(JSON.stringify([...choices, []]))}>{field.type === "timeframe_list" ? "Добавить вариант" : "Добавить набор TF"}</Button></div>
  </div>;
}
