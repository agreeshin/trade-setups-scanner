import {
  defaultHorzScaleBehavior,
  type TimeMark, type TimeScalePoint, type TickMarkWeightValue, type Mutable,
} from "lightweight-charts";
import type { ChartTimeframe } from "./chart-api";

const WEIGHT = { lessThanSecond: 0, second: 10, minute1: 20, minute5: 21, minute30: 22, hour1: 30, day: 50, month: 60, year: 70 };
const INTRADAY: readonly (readonly [divisorMs: number, weight: number])[] = [
  [1_000, WEIGHT.second], [60_000, WEIGHT.minute1], [300_000, WEIGHT.minute5], [1_800_000, WEIGHT.minute30],
  [3_600_000, WEIGHT.hour1], [10_800_000, 31], [21_600_000, 32], [43_200_000, 33],
];
const ACCENT: Record<ChartTimeframe, number> = {
  "1m": WEIGHT.hour1, "2m": WEIGHT.hour1, "5m": WEIGHT.hour1, "10m": WEIGHT.hour1, "15m": WEIGHT.hour1, "30m": WEIGHT.hour1,
  "1h": WEIGHT.day, "2h": WEIGHT.day, "4h": WEIGHT.day,
  "1d": WEIGHT.month, "1w": WEIGHT.month, "1M": WEIGHT.year,
};
type Civil = readonly [year: number, month: number, day: number, hour: number];

const BaseBehavior = defaultHorzScaleBehavior();

export class ChartCalendarAxis extends BaseBehavior {
  private zone: string;
  private calendar: Intl.DateTimeFormat;
  private readonly accent: TickMarkWeightValue;

  constructor(timeframe: ChartTimeframe, timezone: string) {
    super();
    this.accent = ACCENT[timeframe] as TickMarkWeightValue;
    this.zone = timezone;
    this.calendar = ChartCalendarAxis.formatter(timezone);
  }

  private static formatter(timezone: string): Intl.DateTimeFormat {
    return new Intl.DateTimeFormat("en-US", {
      timeZone: timezone, calendar: "gregory", numberingSystem: "latn",
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", hourCycle: "h23",
    });
  }

  get timezone(): string { return this.zone; }

  setTimezone(timezone: string): boolean {
    if (timezone === this.zone) return false;
    this.zone = timezone;
    this.calendar = ChartCalendarAxis.formatter(timezone);
    return true;
  }

  override maxTickMarkWeight(tickMarks: readonly TimeMark[]): TickMarkWeightValue { void tickMarks.length; return this.accent; }

  override fillWeightsForPoints(sortedTimePoints: readonly Mutable<TimeScalePoint>[], startIndex = 0): void {
    if (sortedTimePoints.length === 0) return;
    const civilCache = new Map<number, Civil>();
    const civil = (unix: number): Civil => {
      const cached = civilCache.get(unix);
      if (cached) return cached;
      const parts: Record<string, number> = {};
      for (const part of this.calendar.formatToParts(new Date(unix * 1000))) {
        if (part.type === "year" || part.type === "month" || part.type === "day" || part.type === "hour") parts[part.type] = Number(part.value);
      }
      const value: Civil = [parts.year ?? 0, parts.month ?? 0, parts.day ?? 0, parts.hour ?? 0];
      civilCache.set(unix, value);
      return value;
    };
    const unix = (index: number): number => Number(this.key(sortedTimePoints[index]!.time));
    const weight = (current: number, previous: number): TickMarkWeightValue => {
      const now = civil(current); const before = civil(previous);
      if (now[0] !== before[0]) return WEIGHT.year as TickMarkWeightValue;
      if (now[1] !== before[1]) return WEIGHT.month as TickMarkWeightValue;
      if (now[2] !== before[2]) return WEIGHT.day as TickMarkWeightValue;
      if (now[3] !== before[3]) return WEIGHT.hour1 as TickMarkWeightValue;
      for (let index = INTRADAY.length - 1; index >= 0; index -= 1) {
        const [divisor, value] = INTRADAY[index]!;
        if (Math.floor(previous * 1000 / divisor) !== Math.floor(current * 1000 / divisor)) return value as TickMarkWeightValue;
      }
      return WEIGHT.lessThanSecond as TickMarkWeightValue;
    };

    let previous = startIndex === 0 ? null : unix(startIndex - 1);
    let totalTimeDiff = 0;
    for (let index = startIndex; index < sortedTimePoints.length; index += 1) {
      const current = unix(index);
      if (previous !== null) sortedTimePoints[index]!.timeWeight = weight(current, previous);
      totalTimeDiff += current - (previous ?? current);
      previous = current;
    }
    if (startIndex === 0 && sortedTimePoints.length > 1) {
      const first = unix(0);
      const averageTimeDiff = Math.ceil(totalTimeDiff / (sortedTimePoints.length - 1));
      sortedTimePoints[0]!.timeWeight = weight(first, first - averageTimeDiff);
    }
  }
}
