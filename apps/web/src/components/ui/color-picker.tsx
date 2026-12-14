import * as Popover from "@radix-ui/react-popover";
import { useState, type InputHTMLAttributes, type ReactElement } from "react";
import { Check, ChevronDown } from "lucide-react";
import { Input } from "./input";

const palette = [
  "#ffffff", "#dddddd", "#bbbbbb", "#999999", "#777777", "#555555", "#333333", "#222222", "#111111", "#000000",
  "#ff3030", "#ff9800", "#ffe000", "#4caf50", "#009688", "#00bcd4", "#2962ff", "#673ab7", "#9c27b0", "#e91e63",
  "#ffcdd2", "#ffe0b2", "#fff59d", "#c8e6c9", "#b2dfdb", "#b2ebf2", "#bbdefb", "#d1c4e9", "#e1bee7", "#f8bbd0",
  "#ef9a9a", "#ffcc80", "#fff176", "#81c784", "#80cbc4", "#80deea", "#64b5f6", "#9575cd", "#ba68c8", "#f06292",
  "#ef5350", "#fb8c00", "#fdd835", "#43a047", "#00897b", "#00acc1", "#1976d2", "#5e35b1", "#8e24aa", "#d81b60",
  "#b71c1c", "#e65100", "#f57f17", "#1b5e20", "#004d40", "#006064", "#0d47a1", "#311b92", "#4a148c", "#880e4f",
];
const valid = (value: string) => /^#(?:[\da-f]{3}|[\da-f]{6})$/i.test(value);
const expanded = (value: string) => value.length === 4 ? `#${[...value.slice(1)].map((c) => c + c).join("")}` : value;

export interface ColorPickerProps extends Omit<InputHTMLAttributes<HTMLInputElement>, "type" | "value" | "defaultValue" | "onChange"> {
  defaultValue: string;
  onColorChange?: (color: string) => void;
  trigger?: ReactElement;
  onClear?: (() => void) | undefined;
}

/** Native form value stays HEX; the palette and custom chooser edit the same draft. */
export function ColorPicker({ defaultValue, onColorChange, disabled, trigger, onClear, ...props }: ColorPickerProps) {
  const [value, setValue] = useState(defaultValue);
  const [open, setOpen] = useState(false);
  const current = trigger ? defaultValue : value;
  const color = valid(current) ? expanded(current).toLowerCase() : "#888888";
  const change = (next: string) => { setValue(next); if (valid(next)) onColorChange?.(next); };
  return <div data-slot="color-picker" className="flex min-w-0 items-center gap-2">
    <Popover.Root open={open} onOpenChange={setOpen}>
      <Popover.Trigger asChild>{trigger ?? <button type="button" disabled={disabled} aria-label="Выбрать цвет" className="inline-flex h-9 shrink-0 items-center gap-1 rounded-lg border border-input bg-background px-1.5 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
        <span data-slot="color-swatch" className="size-6 rounded border border-black/15" style={{ backgroundColor: color }} /><ChevronDown aria-hidden="true" className="size-3 text-muted-foreground" />
      </button>}</Popover.Trigger>
      <Popover.Portal><Popover.Content align="start" sideOffset={6} collisionPadding={8} className="z-[100] w-[264px] rounded-lg border border-input bg-popover p-3 text-popover-foreground shadow-lg">
        <div className="grid grid-cols-10 gap-1" aria-label="Палитра цветов">{palette.map((entry) => <button key={entry} type="button" aria-label={entry} aria-pressed={color === entry} title={entry} onClick={() => { change(entry); setOpen(false); }} className="flex aspect-square items-center justify-center rounded-sm border border-black/10 hover:ring-2 hover:ring-ring focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring" style={{ backgroundColor: entry }}>
          {color === entry && <Check className="size-3 text-white drop-shadow-[0_1px_1px_black]" aria-hidden="true" />}
        </button>)}</div>
        <label className="mt-3 flex items-center justify-between gap-2 border-t border-input pt-2 text-xs">Другой цвет<Input type="color" value={color} onChange={(event) => change(event.target.value)} className="h-8 w-12 cursor-pointer p-0.5" /></label>
        {onClear && <Popover.Close asChild><button type="button" className="mt-2 w-full rounded py-1 text-xs hover:bg-accent" onClick={onClear}>Снять флажок</button></Popover.Close>}
      </Popover.Content></Popover.Portal>
    </Popover.Root>
    {!trigger && <Input {...props} disabled={disabled} value={value} onChange={(event) => change(event.target.value)} type="text" spellCheck={false} />}
  </div>;
}
