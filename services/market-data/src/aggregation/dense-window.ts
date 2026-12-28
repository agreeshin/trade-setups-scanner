import { sql, type Kysely } from "kysely";
import type { MarketDataDB } from "../db/schema.js";
import { createAccumulator, type Accumulator, type Timeframe } from "./model.js";

interface Bucket {
  start: number; minutes: number; valid: boolean;
  open: string; high: string; low: string; close: string; volume: string; turnover: string;
  high_at: number; low_at: number;
}

// Only complete, unmarked buckets can bypass the minute-by-minute coverage logic.
export async function readDenseWindow(db: Kysely<MarketDataDB>, id: number, tf: Timeframe,
  from: number, to: number): Promise<Accumulator[] | undefined> {
  if (tf !== "15m" && tf !== "30m" && tf !== "1h") return;
  const first = createAccumulator(tf, from);
  const width = first.endTimeUnix - first.openTimeUnix;
  if (first.openTimeUnix !== from || to <= from || (to - from) % width) return;
  const { rows } = await sql<Bucket>`SELECT
    (floor(extract(epoch FROM open_time) / ${width}::int) * ${width}::int)::float8 AS start,
    count(*)::int AS minutes,
    trim_scale((array_agg(open ORDER BY open_time))[1]) AS open,
    trim_scale(max(high)) AS high, trim_scale(min(low)) AS low,
    trim_scale((array_agg(close ORDER BY open_time DESC))[1]) AS close,
    trim_scale(sum(volume)) AS volume, trim_scale(sum(quote_turnover)) AS turnover,
    extract(epoch FROM (array_agg(open_time ORDER BY high DESC, open_time))[1])::float8 AS high_at,
    extract(epoch FROM (array_agg(open_time ORDER BY low, open_time))[1])::float8 AS low_at,
    bool_and(date_trunc('minute',open_time)=open_time AND low>=0 AND open BETWEEN low AND high
      AND close BETWEEN low AND high AND volume>=0 AND quote_turnover>=0
      AND greatest(high,volume,quote_turnover)<'Infinity'::numeric
      AND greatest(length(open::text),length(high::text),length(low::text),length(close::text),
        length(volume::text),length(quote_turnover::text))<=128) AS valid
    FROM candles WHERE instrument_id=${id} AND open_time>=to_timestamp(${from}) AND open_time<to_timestamp(${to})
      AND NOT EXISTS (SELECT 1 FROM gap_verifications WHERE instrument_id=${id} AND kind='no_trade'
        AND from_ts<to_timestamp(${to}) AND to_ts>=to_timestamp(${from}))
    GROUP BY 1 ORDER BY 1`.execute(db);
  // The canonical key guarantees distinct minutes once alignment has been checked.
  if (rows.length !== (to - from) / width || rows.some((r, i) =>
    !r.valid || r.minutes !== width / 60 || r.start !== from + i * width)) return;
  return rows.map(r => ({ ...createAccumulator(tf, r.start), observedMinutes: r.minutes,
    firstMinuteOpenTimeUnix: r.start, lastMinuteOpenTimeUnix: r.start + width - 60,
    dataThroughUnix: r.start + width, highTimeUnix: r.high_at, lowTimeUnix: r.low_at,
    candle: { open: r.open, high: r.high, low: r.low, close: r.close, volume: r.volume, quoteTurnover: r.turnover },
  }));
}
