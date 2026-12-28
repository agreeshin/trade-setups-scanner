WITH candidates AS MATERIALIZED (
    SELECT id,instrument_id,from_ts,to_ts,status,checkpoint_ts,left(error,1000) AS error,
           created_at,updated_at,$1::text=ANY(requested_by) AS owned
    FROM backfill_jobs
    WHERE ($2::int IS NULL OR id<$2) AND ($3::int IS NULL OR instrument_id=$3)
    ORDER BY id DESC LIMIT ($4::bigint+1)
), page AS (
    SELECT * FROM candidates ORDER BY id DESC LIMIT $4
), counts AS (
    -- Counts describe the entire queue, independently of the page and instrument.
    SELECT jsonb_build_object(
        'queued',count(*) FILTER (WHERE status='queued'),
        'running',count(*) FILTER (WHERE status='running'),
        'done',count(*) FILTER (WHERE status='done'),
        'cancel_requested',count(*) FILTER (WHERE status='cancel_requested'),
        'cancelled',count(*) FILTER (WHERE status='cancelled'),
        'failed',count(*) FILTER (WHERE status='failed')) AS totals
    FROM backfill_jobs
)
SELECT jsonb_build_object(
    'jobs',coalesce(jsonb_agg(jsonb_build_object(
        'id',id,'instrumentId',instrument_id,'status',status,'error',error,
        'fromUnix',extract(epoch FROM from_ts)::bigint,
        'toUnix',extract(epoch FROM to_ts)::bigint+60,
        'checkpointUnix',extract(epoch FROM checkpoint_ts)::bigint,
        'createdAt',to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
        'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
        'requestedByCaller',owned) ORDER BY id DESC),'[]'::jsonb),
    'nextBeforeId',CASE WHEN (SELECT count(*) FROM candidates)>$4 THEN min(id) END,
    'counts',(SELECT totals FROM counts))
FROM page
