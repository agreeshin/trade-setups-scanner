import { nextZonedDay } from "../lib/datetime-format";

/** One palette/geometry for the Setups Analytics study chart and its retrospective counterpart. */
export const CHART_STYLE = {
  width: 900, height: 320, left: 80, right: 872, top: 66, bottom: 258,
  // Design tokens follow the interface theme; the SVG uses them as presentation values.
  background: "var(--color-background)", foreground: "var(--color-foreground)", line: "var(--color-primary)",
  positive: "var(--color-success)", negative: "var(--color-danger)", axis: "var(--color-muted-foreground)", grid: "var(--color-input)", trend: "var(--color-warning)",
};
export function calendarDays(firstDay: number, lastDay: number): number[] {
  const days: number[] = [];
  if (!Number.isFinite(firstDay) || !Number.isFinite(lastDay)) return days;
  for (let day = firstDay; day <= lastDay;) {
    days.push(day);
    const nextDay = nextZonedDay(day);
    if (!Number.isFinite(nextDay) || nextDay <= day) break;
    day = nextDay;
  }
  return days;
}
