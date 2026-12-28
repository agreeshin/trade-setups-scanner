WITH selected AS MATERIALIZED (
    SELECT i.id,i.symbol,coalesce(c.enabled,false) raw_enabled,
           floor(extract(epoch FROM w.latest_open_time))::bigint latest,
           floor(extract(epoch FROM w.latest_received_at)*1000)::bigint registered
    FROM instruments i LEFT JOIN collection_targets c ON c.instrument_id=i.id
    LEFT JOIN instrument_watermarks w ON w.instrument_id=i.id
    WHERE i.id>$2 AND CASE WHEN $1::int IS NOT NULL THEN i.id=$1 ELSE c.instrument_id IS NOT NULL
        OR EXISTS(SELECT FROM aggregation_targets a WHERE a.instrument_id=i.id) END
    ORDER BY i.id LIMIT $3
), jobs AS MATERIALIZED (
    SELECT s.*,j.id job_id,j.status,j.error,j.updated_at,j.cursor_unix,j.checkpoint->'live' progress,
        CASE WHEN registered >= (latest+60)*1000 THEN registered-(latest+60)*1000 END lag_ms
    FROM selected s LEFT JOIN LATERAL (
        SELECT * FROM aggregation_jobs WHERE instrument_id=s.id AND kind='live'
        ORDER BY (status IN ('queued','running')) DESC,updated_at DESC,id DESC LIMIT 1
    ) j ON true
)
SELECT jsonb_build_object('instrumentId',j.id,'symbol',symbol,'rawEnabled',raw_enabled,
    'rawLatestOpenTimeUnix',latest,'expectedRawOpenTimeUnix',$4::bigint-60,
    'rawWaiting',raw_enabled AND (latest IS NULL OR latest<$4-60),'rawRegistrationLagMs',lag_ms,
    'job',CASE WHEN job_id IS NOT NULL THEN jsonb_build_object('id',job_id,'status',status,'phase',progress->'phase',
        'cursorUnix',cursor_unix,'goalUnix',CASE WHEN progress->'started'='true' THEN progress->'goalUnix' END,
        'admitted',coalesce(progress->'admitted','false'::jsonb),'error',error,
        'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')) END,
    'timeframes',frames.items),progress
FROM jobs j CROSS JOIN LATERAL (
    SELECT jsonb_agg(jsonb_build_object('timeframe',k.tf,'enabled',coalesce(t.enabled,false),'state',r.state,
        'floorUnix',j.progress->'floors'->k.tf,'head',CASE WHEN h.instrument_id IS NOT NULL THEN jsonb_build_object(
        'openTimeUnix',h.open_time_unix,'endTimeUnix',h.end_time_unix,'realMinutes',h.real_minutes,
        'expectedMinutes',h.expected_minutes,'dataThroughUnix',h.data_through_unix,'maxMinuteUnix',h.max_minute_unix,
        'sourceThroughUnix',m.through,'computedAt',to_char(h.computed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
        'stale',r.state<>'fresh','registrationToHeadMs',CASE WHEN r.state='fresh' AND j.lag_ms IS NOT NULL
          AND h.max_minute_unix=j.latest AND m.computed>=j.registered THEN m.computed-j.registered END) END) ORDER BY k.ord) items
    FROM unnest($5::text[],$6::bigint[]) WITH ORDINALITY k(tf,lo,ord)
    LEFT JOIN aggregation_targets t ON t.instrument_id=j.id AND t.timeframe=k.tf
    LEFT JOIN aggregation_heads h ON h.instrument_id=j.id AND h.timeframe=k.tf
    CROSS JOIN LATERAL (SELECT CASE WHEN jsonb_typeof(h.provenance->'sourceThroughUnix')='number'
        THEN (h.provenance->>'sourceThroughUnix')::numeric END through,
        floor(extract(epoch FROM h.computed_at)*1000)::bigint computed) m
    CROSS JOIN LATERAL (SELECT CASE
        WHEN NOT j.raw_enabled THEN 'disabled' WHEN j.status='failed' THEN 'failed'
        WHEN j.error='waiting_raw' THEN 'waiting_raw' WHEN starts_with(j.error,'waiting_') THEN 'throttled'
        WHEN j.progress->>'phase'='bootstrap' THEN 'warming' WHEN j.progress->>'phase'='catchup' THEN 'catching_up'
        WHEN j.latest IS NULL OR j.latest<$4-60 THEN 'waiting_raw'
        WHEN t.enabled AND j.status IN ('queued','running') AND j.progress->>'phase'='fresh' AND j.cursor_unix>=$4
          AND h.open_time_unix=k.lo AND m.through>=$4
          AND h.provenance->>'sourceEpoch'=(SELECT epoch::text FROM candle_source_identity WHERE id=1)
          AND NOT EXISTS(SELECT FROM aggregation_dirty d WHERE d.instrument_id=j.id AND d.generation>=h.revision
            AND d.spans && int8multirange(int8range(h.open_time_unix,greatest(h.open_time_unix,least(h.end_time_unix,$4))))) THEN 'fresh'
        WHEN j.job_id IS NOT NULL THEN 'catching_up' ELSE 'pending' END state) r
) frames ORDER BY j.id
