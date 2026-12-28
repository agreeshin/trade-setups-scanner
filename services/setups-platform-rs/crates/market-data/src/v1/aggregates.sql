WITH saved AS (
    (SELECT false AS is_head,c.* FROM aggregated_candles c
     WHERE instrument_id=$1 AND timeframe=$2 AND open_time_unix>=$3 AND open_time_unix<$4
       AND end_time_unix<=$5 AND ($6 OR real_minutes=expected_minutes) AND ($7 OR real_minutes>0)
       AND ($8::bigint IS NULL OR open_time_unix>$8) ORDER BY open_time_unix LIMIT $9)
    UNION ALL
    SELECT true,h.* FROM aggregation_heads h WHERE $10 AND instrument_id=$1 AND timeframe=$2
      AND open_time_unix>=$3 AND open_time_unix<$4
)
SELECT is_head,jsonb_build_object(
    'instrumentId',instrument_id,'timeframe',timeframe,'openTimeUnix',open_time_unix,'endTimeUnix',end_time_unix,
    'candle',CASE WHEN real_minutes>0 THEN jsonb_build_object('open',open::text,'high',high::text,'low',low::text,
        'close',close::text,'volume',volume::text,'quoteTurnover',quote_turnover::text) END,
    'timeClosed',end_time_unix<=$11,'realComplete',real_minutes=expected_minutes,
    'realMinutes',real_minutes,'expectedMinutes',expected_minutes,'dataThroughUnix',data_through_unix,
    'maxMinuteUnix',max_minute_unix,'quality',quality,'provenance',provenance,
    'computedAt',to_char(computed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
    'materializationAgeSeconds',greatest(0,$11-floor(extract(epoch FROM computed_at))::bigint),
    'sourceLagSeconds',CASE WHEN data_through_unix IS NOT NULL THEN greatest(0,least($11,end_time_unix)-data_through_unix) END,
    'revision',revision::text,'current',is_head,'liveEnabled',$12::boolean,'stale',is_head AND NOT $12
) FROM saved ORDER BY is_head,open_time_unix
