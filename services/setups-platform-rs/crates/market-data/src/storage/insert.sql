-- Only RETURNING rows advance revisions, coverage and the half-open read guard.
WITH added AS (
    INSERT INTO candles(instrument_id, open_time, open, high, low, close, volume, quote_turnover)
    SELECT instrument_id, open_time, open, high, low, close, volume, quote_turnover
    FROM jsonb_to_recordset($1) AS k(instrument_id integer, open_time timestamptz,
        open numeric, high numeric, low numeric, close numeric, volume numeric, quote_turnover numeric)
    ORDER BY instrument_id, open_time
    ON CONFLICT ON CONSTRAINT candles_pkey DO NOTHING
    RETURNING instrument_id, open_time
), ranges AS (
    SELECT instrument_id, min(open_time) AS lo, max(open_time) + interval '1 minute' AS hi
    FROM added GROUP BY instrument_id
), heads AS (
    UPDATE candle_insert_heads h SET revision = h.revision + 1,
        pruned_through_revision = greatest(h.pruned_through_revision, h.revision + 1 - 1024)
    FROM ranges r WHERE h.instrument_id = r.instrument_id
    RETURNING h.instrument_id, h.revision, h.pruned_through_revision, r.lo, r.hi
), logged AS (
    INSERT INTO candle_insert_journal(instrument_id, revision, from_ts, to_ts)
    SELECT instrument_id, revision, lo, hi FROM heads RETURNING instrument_id
), pruned AS (
    DELETE FROM candle_insert_journal j USING heads h
    WHERE h.pruned_through_revision > 0 AND j.instrument_id = h.instrument_id
        AND j.revision <= h.pruned_through_revision
), delta AS (
    -- While rebuilding, the next page owns everything beyond the saved cursor.
    SELECT a.instrument_id, h.revision,
        (CASE WHEN s.build_complete THEN s.source_revision ELSE s.build_revision END)
            IS DISTINCT FROM h.revision - 1 AS stale,
        count(*) FILTER (WHERE s.build_complete OR a.open_time <= s.candle_cursor) AS n,
        min(a.open_time) FILTER (WHERE s.build_complete OR a.open_time <= s.candle_cursor) AS lo,
        max(a.open_time) FILTER (WHERE s.build_complete OR a.open_time <= s.candle_cursor) AS hi
    FROM added a JOIN heads h USING(instrument_id) JOIN coverage_summaries s USING(instrument_id)
    GROUP BY a.instrument_id, h.revision, s.instrument_id
), covered AS (
    -- A revision gap resets scratch state only, never the last published summary.
    UPDATE coverage_summaries s SET
        build_complete = s.build_complete AND NOT d.stale,
        build_revision = d.revision,
        build_total = CASE WHEN d.stale THEN 0 ELSE s.build_total + d.n END,
        build_first = CASE WHEN NOT d.stale THEN least(s.build_first, d.lo) END,
        build_last = CASE WHEN NOT d.stale THEN greatest(s.build_last, d.hi) END,
        build_verified = CASE WHEN d.stale THEN 0 ELSE s.build_verified END,
        candle_cursor = CASE WHEN NOT d.stale THEN s.candle_cursor END,
        verification_cursor = CASE WHEN d.stale THEN 0 ELSE s.verification_cursor END,
        build_updated_at = CASE WHEN d.stale THEN statement_timestamp() ELSE s.build_updated_at END,
        total_candles = CASE WHEN s.build_complete AND NOT d.stale THEN s.total_candles + d.n ELSE s.total_candles END,
        first_minute = CASE WHEN s.build_complete AND NOT d.stale THEN least(s.first_minute, d.lo) ELSE s.first_minute END,
        last_minute = CASE WHEN s.build_complete AND NOT d.stale THEN greatest(s.last_minute, d.hi) ELSE s.last_minute END,
        source_revision = CASE WHEN s.build_complete AND NOT d.stale THEN d.revision ELSE s.source_revision END,
        updated_at = CASE WHEN s.build_complete AND NOT d.stale THEN statement_timestamp() ELSE s.updated_at END
    FROM delta d WHERE s.instrument_id = d.instrument_id RETURNING s.instrument_id
)
SELECT (SELECT count(*) FROM added), (SELECT count(*) FROM ranges),
       (SELECT count(*) FROM logged), (SELECT count(*) FROM covered)
