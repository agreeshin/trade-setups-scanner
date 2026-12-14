import * as Popover from "@radix-ui/react-popover";
import { ArrowRight, ChevronRight, Eraser, Minus, MousePointer2, MoveHorizontal, MoveVertical, Ruler, Slash, Trash2, TrendingDown, TrendingUp } from "lucide-react";
import { Button } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import type { ChartTool } from "../lib/chart-adapter";
import type { ChartDrawing, ChartDrawingStyle } from "../lib/chart-workspace";

const groups = [
  ["Линии", Slash, [["trend", "Отрезок", Slash], ["horizontal", "Горизонтальная линия", Minus], ["horizontalRay", "Горизонтальный луч", ArrowRight]]],
  ["Позиции", TrendingUp, [["shortPosition", "Short Position", TrendingDown], ["longPosition", "Long Position", TrendingUp]]],
  ["Измерения", Ruler, [["priceRange", "Price Range", MoveVertical], ["dateRange", "Date Range", MoveHorizontal]]],
] as const;
const iconClass = "relative size-10 aria-pressed:bg-primary/15 aria-pressed:text-primary md:size-8";

export function DrawingPalette({ tool, onChoose }: { tool: ChartTool; onChoose: (tool: ChartTool) => void }) {
  return <div role="group" aria-label="Инструменты рисования" className="flex min-h-0 shrink-0 flex-col gap-1 overflow-y-auto border-r border-input/60 bg-card p-1">
    <Button variant="ghost" size="icon" className={iconClass} aria-label="Курсор" title="Курсор" aria-pressed={tool === "cursor"} onClick={() => onChoose("cursor")}><MousePointer2 aria-hidden className="size-4" /></Button>
    {groups.map(([label, GroupIcon, items]) => {
      const current = items.find(([kind]) => tool === kind);
      const Icon = current?.[2] ?? GroupIcon;
      return <Popover.Root key={label}>
        <Popover.Trigger asChild><Button variant="ghost" size="icon" className={iconClass} aria-label={label} title={current?.[1] ?? label} aria-pressed={!!current}>
          <Icon aria-hidden className="size-4" /><ChevronRight aria-hidden className="absolute bottom-1 right-0 size-2.5" />
        </Button></Popover.Trigger>
        <Popover.Portal><Popover.Content aria-label={label} side="right" align="start" sideOffset={6} collisionPadding={6} className="z-50 grid max-h-[var(--radix-popover-content-available-height)] gap-1 overflow-y-auto rounded-lg border border-input bg-card p-1 text-card-foreground shadow-card">
          {items.map(([kind, name, ItemIcon]) => <Popover.Close key={kind} asChild><Button variant="ghost" size="sm" className="h-10 justify-start aria-pressed:text-primary md:h-8" aria-pressed={tool === kind} onClick={() => onChoose(kind)}><ItemIcon aria-hidden className="size-4" />{name}</Button></Popover.Close>)}
        </Popover.Content></Popover.Portal>
      </Popover.Root>;
    })}
    <Button variant="ghost" size="icon" className={iconClass} aria-label="Удалить фигуру" title="Удалить фигуру" aria-pressed={tool === "erase"} onClick={() => onChoose(tool === "erase" ? "cursor" : "erase")}><Eraser aria-hidden className="size-4" /></Button>
  </div>;
}

export function DrawingStyleBar({ drawing, onChange, onDelete }: { drawing: ChartDrawing; onChange: (style: ChartDrawingStyle) => void; onDelete: () => void }) {
  const { color, width, lineStyle, stopColor, targetColor } = drawing;
  const update = (patch: Partial<ChartDrawingStyle>) => onChange({ color, width, lineStyle, stopColor, targetColor, ...patch });
  const colorControl = (key: "color" | "stopColor" | "targetColor", label: string) => <Input type="color" aria-label={label} title={label} className="size-8 cursor-pointer p-0.5" value={drawing[key]} onChange={(event) => update({ [key]: event.target.value })} />;
  return <div role="group" aria-label="Стиль фигуры" className="absolute inset-x-1 top-2 z-20 mx-auto flex w-fit max-w-[calc(100%-0.5rem)] flex-wrap items-center justify-center gap-1 rounded-lg border border-input bg-card p-1 shadow-card">
    {colorControl("color", "Цвет линии")}
    <Select aria-label="Толщина линии" className="h-8 w-16 gap-1 px-1 text-xs" value={width} onChange={(event) => update({ width: Number(event.target.value) })}>
      {[1, 2, 3, 4, 5].map((value) => <option key={value} value={value}>{value} px</option>)}
    </Select>
    <Select aria-label="Тип линии" className="h-8 w-28 gap-1 px-1 text-xs" value={lineStyle} onChange={(event) => update({ lineStyle: event.target.value as ChartDrawingStyle["lineStyle"] })}>
      <option value="solid">Сплошная</option><option value="dashed">Штриховая</option><option value="dotted">Точечная</option>
    </Select>
    {(drawing.kind === "shortPosition" || drawing.kind === "longPosition") && <>{colorControl("stopColor", "Цвет зоны риска")}{colorControl("targetColor", "Цвет зоны цели")}</>}
    <Button variant="ghost" size="icon" className="size-8 text-danger" aria-label="Удалить выбранную фигуру" title="Удалить выбранную фигуру" onClick={onDelete}><Trash2 aria-hidden className="size-4" /></Button>
  </div>;
}
