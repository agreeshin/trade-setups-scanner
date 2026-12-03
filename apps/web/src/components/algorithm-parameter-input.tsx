import type { FieldControlProps } from "./ui/field";
import { Checkbox } from "./ui/checkbox";
import { Input } from "./ui/input";
import { Select } from "./ui/select";
import { Button } from "./ui/button";
import type { ParameterField } from "../lib/algorithm-parameters";

function arrayValue(raw: string): unknown[] | null {
  try { const value: unknown = JSON.parse(raw); return Array.isArray(value) ? value : null; } catch { return null; }
}

export function ParameterInput({ field, value, onChange, label, numeric = false, ...control }: Partial<FieldControlProps> & {
  field: ParameterField; value: string; onChange: (value: string) => void; label: string; numeric?: boolean;
}) {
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

/** A bounded list of subsets, never the product of independent search coordinates. */
export function TimeframeChoices({ field, value, onChange, label, ...control }: FieldControlProps & {
  field: ParameterField; value: string; onChange: (value: string) => void; label: string;
}) {
  const choices = arrayValue(value);
  const limit = field.optimization?.maxChoices ?? 256;
  if (!choices || choices.length > limit || choices.some((item) => !Array.isArray(item))) return <Input {...control} aria-label={label} maxLength={8192} value={value} onChange={(event) => onChange(event.target.value)} />;
  return <div {...control} role="group" aria-label={label} className="grid gap-3">
    {choices.map((choice, index) => <div key={index} className="grid gap-2 rounded-md border border-input p-3">
      <ParameterInput field={field} label={`${label}, набор ${index + 1}`} value={JSON.stringify(choice)} onChange={(next) => onChange(JSON.stringify(choices.map((item, offset) => offset === index ? JSON.parse(next) as unknown : item)))} />
      <div><Button type="button" variant="outline" disabled={choices.length <= 1} aria-label={`Удалить: ${label}, набор ${index + 1}`} onClick={() => onChange(JSON.stringify(choices.filter((_, offset) => offset !== index)))}>Удалить набор</Button></div>
    </div>)}
    <div><Button type="button" variant="outline" disabled={choices.length >= limit} aria-label={`Добавить: ${label}`} onClick={() => onChange(JSON.stringify([...choices, []]))}>Добавить набор TF</Button></div>
  </div>;
}
