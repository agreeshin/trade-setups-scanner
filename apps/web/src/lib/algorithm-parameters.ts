export type ParameterValue = string | number | boolean | null | string[];
export interface AlgorithmParams { [key: string]: ParameterValue | AlgorithmParams }
export interface ParameterField {
  key: string; label: string; type: "decimal" | "integer" | "boolean" | "enum" | "timeframe_set" | "timeframe_list" | "nullable";
  unit: string; min?: number; max?: number; step?: number;
  pointer?: string; wireType?: "number" | "boolean" | "string" | "array"; default?: ParameterValue;
  optionLabels?: string[]; ordered?: boolean;
  /** Серверное пояснение для пользователя: на что влияет параметр. */
  description?: string;
  options?: (string | boolean)[]; minItems?: number; maxItems?: number; uniqueItems?: boolean;
  optimization?: { enabledByDefault: boolean; values: ParameterValue[]; maxChoices?: number };
}

export type IndicatorParameterGroupId = "pivot-high-ray" | "imbalance" | "rsi-divergence";
export interface IndicatorParameterGroup { id: IndicatorParameterGroupId; title: string; fields: ParameterField[] }

const indicatorGroupDefinitions: { id: IndicatorParameterGroupId; pointer: string; title: string }[] = [
  { id: "pivot-high-ray", pointer: "pivot", title: "Экстремум" },
  { id: "imbalance", pointer: "imbalance", title: "Имбаланс" },
  { id: "rsi-divergence", pointer: "divergence", title: "RSI-дивергенция" },
];
const indicatorLabels: Record<string, string> = {
  length: "Период RSI", leftBars: "Слева, свечей", rightBars: "Справа, свечей",
  maxLag: "Допуск, свечей", maxDistance: "Макс. расстояние, свечей", minMultiplicity: "Мин. кратность",
  leftMinutes: "Слева, минут", rightMinutes: "Справа, минут", confirmationMinutes: "Таймфрейм экстремумов",
  timeframes: "Исходные периоды зон", minWidthPercent: "Минимальная ширина, %",
};
export const indicatorParameterLabel = (_id: IndicatorParameterGroupId | "rsi-wilder", parameter: string): string => indicatorLabels[parameter] ?? parameter;

function indicatorGroup(field: ParameterField): IndicatorParameterGroupId | null {
  if (field.key === "requireDivergence" || field.key === "divergenceTimeframes") return "rsi-divergence";
  const root = field.pointer?.startsWith("/") ? field.pointer.slice(1).split("/")[0] : undefined;
  return indicatorGroupDefinitions.find((group) => group.pointer === root)?.id ?? null;
}

export function algorithmParameterLabel(field: ParameterField): string {
  const group = indicatorGroup(field);
  if (group) {
    if (field.key === "requireDivergence") return "Требовать медвежью RSI-дивергенцию";
    if (field.key === "divergenceTimeframes") return "Периоды RSI-дивергенции (ANY)";
    return indicatorParameterLabel(group, field.pointer!.split("/").at(-1)!);
  }
  return field.label;
}

export function algorithmParameterDisplayLabel(field: ParameterField): string {
  return `${algorithmParameterLabel(field)}${!indicatorGroup(field) && field.unit ? ` (${field.unit})` : ""}`;
}

export function groupIndicatorParameters(fields: ParameterField[]): { ungrouped: ParameterField[]; groups: IndicatorParameterGroup[] } {
  return {
    ungrouped: fields.filter((field) => indicatorGroup(field) === null),
    groups: indicatorGroupDefinitions.map((group) => ({ id: group.id, title: group.title, fields: fields.filter((field) => indicatorGroup(field) === group.id) })).filter((group) => group.fields.length > 0),
  };
}

function parameterPath(field: ParameterField): string[] {
  if (field.pointer !== undefined && !field.pointer.startsWith("/")) throw new Error(`Invalid parameter pointer: ${field.key}`);
  const path = field.pointer === undefined ? [field.key] : field.pointer.slice(1).split("/").map((key) => key.replace(/~1/g, "/").replace(/~0/g, "~"));
  if (path.some((key) => !key || ["__proto__", "constructor", "prototype"].includes(key))) throw new Error(`Invalid parameter path: ${field.key}`);
  return path;
}
const object = (value: unknown): value is AlgorithmParams => value !== null && typeof value === "object" && !Array.isArray(value);

export function getParameter(params: AlgorithmParams, field: ParameterField): ParameterValue | AlgorithmParams | undefined {
  let value: ParameterValue | AlgorithmParams | undefined = params;
  for (const key of parameterPath(field)) value = object(value) && Object.hasOwn(value, key) ? value[key] : undefined;
  return value === undefined ? field.default : value;
}

/** Copy only the edited path; saved baselines and sibling settings remain untouched. */
export function setParameter(params: AlgorithmParams, field: ParameterField, value: ParameterValue): AlgorithmParams {
  const path = parameterPath(field);
  const result = { ...params };
  let target = result;
  for (const key of path.slice(0, -1)) {
    const child = target[key];
    const next = object(child) ? { ...child } : {};
    target[key] = next; target = next;
  }
  target[path[path.length - 1]!] = value;
  return result;
}

export function parameterText(value: unknown): string {
  if (value !== null && typeof value === "object") return JSON.stringify(value);
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return "null";
}

export function formatParameter(value: unknown): string {
  const text = parameterText(value);
  return text.length > 2048 ? `${text.slice(0, 2048)}... [truncated]` : text;
}

export function unlistedParameters(params: AlgorithmParams, fields: ParameterField[]): [string, ParameterValue | AlgorithmParams][] {
  const roots = new Set(fields.map((field) => parameterPath(field)[0]));
  return Object.entries(params).filter(([key]) => !roots.has(key));
}

const isTimeframes = (field: ParameterField) => field.type === "timeframe_set" || field.type === "timeframe_list";

export function parseParameter(field: ParameterField, raw: string, algorithm = true): ParameterValue {
  const text = raw.trim();
  const invalid = (reason: string): never => { throw new Error(`Проверьте «${field.label}»: ${reason}.`); };
  if (field.type === "enum") {
    if (!text || !field.options?.includes(text)) return invalid("выберите допустимый вариант");
    return text;
  }
  if (isTimeframes(field)) {
    let value: unknown;
    try { value = JSON.parse(text); } catch { return invalid("выберите набор TF"); }
    const options = field.options?.filter((item): item is string => typeof item === "string") ?? [];
    if (!Array.isArray(value) || value.length < (field.minItems ?? 1) || value.length > (field.maxItems ?? options.length)
      || value.some((tf) => typeof tf !== "string" || !options.includes(tf)) || new Set(value).size !== value.length) return invalid("нужны различные допустимые TF");
    if (field.type === "timeframe_list") return value as string[];
    return (value as string[]).slice().sort((a, b) => options.indexOf(a) - options.indexOf(b));
  }
  if (field.type === "boolean") {
    if (text !== "true" && text !== "false") return invalid("true или false");
    const value = text === "true";
    if (field.options && !field.options.includes(value)) return invalid("недопустимое boolean-значение");
    return value;
  }
  if (field.type === "nullable" && text === "null") return null;
  const value = Number(text);
  if (!text || !Number.isFinite(value) || (field.min !== undefined && value < field.min) || (field.max !== undefined && value > field.max)
    || (field.type === "integer" && !Number.isSafeInteger(value))) return invalid(`от ${field.min} до ${field.max}${field.type === "integer" ? ", целое число" : ""}${field.type === "nullable" ? " или null (гейт отключён)" : ""}`);
  if (algorithm && field.type === "decimal" && field.wireType !== "number") {
    if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(text)) return invalid("используйте десятичную запись с точкой");
    return text;
  }
  if (field.wireType === "number") {
    const match = /^([+-]?(?:\d+(?:\.\d*)?|\.\d+))(?:e([+-]?\d+))?$/i.exec(text);
    if (!match) return invalid("используйте десятичную запись с точкой");
    if (field.type === "decimal" && field.step !== undefined && field.step > 0 && field.step < 1) {
      const mantissa = match[1]!;
      const digits = mantissa.replace(/[+.-]/g, "");
      const significant = digits.replace(/0+$/, "");
      const scale = (mantissa.split(".")[1]?.length ?? 0) - Number(match[2] ?? 0) - (digits.length - significant.length);
      if (significant && scale > Math.round(-Math.log10(field.step))) return invalid(`шаг ${field.step}`);
    }
  }
  return value;
}

export function parameterChoicesText(field: ParameterField, values: ParameterValue[]): string {
  return isTimeframes(field) ? JSON.stringify(values) : values.map(String).join(", ");
}

export function parseParameterChoices(field: ParameterField, raw: string, algorithm = true): ParameterValue[] {
  const limit = field.optimization?.maxChoices ?? 256;
  if (raw.length > 8192) throw new Error(`«${field.label}»: домен слишком длинный.`);
  let parts: unknown[];
  if (isTimeframes(field)) {
    const value: unknown = JSON.parse(raw);
    if (!Array.isArray(value) || value.some((item) => !Array.isArray(item))) throw new Error(`«${field.label}»: нужен список наборов TF.`);
    parts = value;
  } else parts = raw.split(",");
  if (!parts.length || parts.length > limit) throw new Error(`«${field.label}»: от 1 до ${limit} значений в домене.`);
  const seen = new Set<string>();
  return parts.map((part) => parseParameter(field, isTimeframes(field) ? JSON.stringify(part) : String(part), algorithm)).filter((value) => {
    // Keep legacy decimal strings exact; TF-set equality uses canonical option order.
    const key = `${typeof value}:${parameterText(value)}`;
    if (seen.has(key)) {
      if (field.type === "enum" || field.type === "timeframe_list") throw new Error(`«${field.label}»: повтор варианта перебора.`);
      return false;
    }
    seen.add(key); return true;
  });
}
