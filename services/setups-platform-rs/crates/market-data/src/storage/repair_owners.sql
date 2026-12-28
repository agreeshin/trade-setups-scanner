WITH ownership AS (
    SELECT k.tf,c.open_time_unix lo,c.end_time_unix hi
    FROM unnest($4::text[],$5::bigint[]) k(tf,first_open)
    CROSS JOIN LATERAL (
        SELECT open_time_unix,end_time_unix FROM aggregated_candles
        WHERE instrument_id=$1 AND timeframe=k.tf AND open_time_unix>=k.first_open
          AND open_time_unix<$3 AND end_time_unix>$2 ORDER BY open_time_unix LIMIT $6
    ) c
    UNION ALL
    SELECT timeframe,open_time_unix,end_time_unix FROM aggregation_heads
    WHERE instrument_id=$1 AND open_time_unix<$3 AND end_time_unix>$2
    UNION ALL
    SELECT tf,CASE WHEN kind='live' THEN greatest(effective_from_unix,(checkpoint->'live'->'floors'->>tf)::bigint)
                   ELSE effective_from_unix END,
           CASE WHEN kind='live' THEN cursor_unix ELSE least(cursor_unix,effective_to_unix) END
    FROM aggregation_jobs CROSS JOIN LATERAL unnest(timeframes) AS f(tf)
    WHERE instrument_id=$1 AND kind IN ('history','live') AND effective_from_unix<$3 AND cursor_unix>$2
), merged AS (
    SELECT tf,range_agg(int8range(greatest(lo,$2),least(hi,$3))) spans FROM ownership
    WHERE lo<hi AND lo<$3 AND hi>$2 GROUP BY tf
)
SELECT tf,lower(r),upper(r) FROM merged CROSS JOIN LATERAL unnest(spans) r
ORDER BY lower(r) LIMIT $7
