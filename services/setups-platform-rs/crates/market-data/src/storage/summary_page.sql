WITH head AS (
    SELECT * FROM coverage_summaries WHERE instrument_id=$1
), candles_page AS (
    SELECT open_time FROM candles WHERE instrument_id=$1
      AND open_time > coalesce((SELECT candle_cursor FROM head),'-infinity'::timestamptz)
    ORDER BY open_time LIMIT $2
), checks_page AS (
    SELECT id,kind,from_ts,to_ts FROM gap_verifications WHERE instrument_id=$1
      AND id > (SELECT verification_cursor FROM head) ORDER BY id LIMIT $2
), page AS (
    SELECT c.n < $2 AND v.n < $2 AS done, h.build_total+c.n AS total,
        least(h.build_first,c.first_at) AS first_at, greatest(h.build_last,c.last_at) AS last_at,
        coalesce(c.last_at,h.candle_cursor) AS candle_cursor,
        coalesce(v.last_id,h.verification_cursor) AS verification_cursor,
        h.build_verified+v.minutes AS verified
    FROM head h CROSS JOIN (
        SELECT count(*) AS n,min(open_time) AS first_at,max(open_time) AS last_at FROM candles_page
    ) c CROSS JOIN (
        SELECT count(*) AS n,max(id) AS last_id,
            coalesce(sum(floor(extract(epoch FROM (to_ts-from_ts))/60)+1) FILTER (WHERE kind='no_trade'),0)::bigint AS minutes
        FROM checks_page
    ) v
)
UPDATE coverage_summaries s SET
    build_total=p.total,build_first=p.first_at,build_last=p.last_at,build_verified=p.verified,
    candle_cursor=p.candle_cursor,verification_cursor=p.verification_cursor,
    build_complete=p.done,build_updated_at=statement_timestamp(),
    first_minute=CASE WHEN p.done THEN p.first_at ELSE s.first_minute END,
    last_minute=CASE WHEN p.done THEN p.last_at ELSE s.last_minute END,
    total_candles=CASE WHEN p.done THEN p.total ELSE s.total_candles END,
    verified_minutes=CASE WHEN p.done THEN p.verified ELSE s.verified_minutes END,
    source_revision=CASE WHEN p.done THEN s.build_revision ELSE s.source_revision END,
    updated_at=CASE WHEN p.done THEN statement_timestamp() ELSE s.updated_at END
FROM page p WHERE s.instrument_id=$1 RETURNING s.build_complete
