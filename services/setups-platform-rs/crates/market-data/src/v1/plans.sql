WITH raw AS (
    SELECT i.plan_id,i.status AS dispatch,i.aggregation_status,p.status AS plan_status,
        r.status AS job,a.status AS aggregate_job,a.error AS aggregate_error,
        CASE WHEN i.raw_ready OR r.status='done' THEN 'done'
             WHEN i.status='failed' OR r.status='failed' THEN 'failed'
             WHEN p.status='cancelled' OR i.status='cancelled' OR r.status='cancelled' THEN 'cancelled'
             WHEN r.status IS NOT NULL THEN r.status
             WHEN i.error IS NOT NULL THEN 'throttled' ELSE 'pending' END AS phase
    FROM backfill_plan_items i JOIN backfill_plans p ON p.id=i.plan_id
    LEFT JOIN backfill_jobs r ON r.id=i.job_id LEFT JOIN aggregation_jobs a ON a.id=i.aggregation_job_id
    WHERE $1::int IS NULL OR i.plan_id=$1
), items AS (
    SELECT *,CASE WHEN aggregate_job='queued' AND aggregate_error IS NOT NULL THEN 'throttled'
        WHEN aggregate_job IS NOT NULL THEN aggregate_job
        WHEN plan_status='cancelled' OR phase='cancelled' THEN 'cancelled'
        WHEN phase='failed' THEN 'failed' WHEN phase<>'done' THEN 'waiting_raw'
        WHEN aggregation_status='waiting_raw' THEN 'pending' ELSE aggregation_status END AS htf
    FROM raw
), stats AS (
    SELECT p.id,count(i.plan_id) AS total,count(*) FILTER(WHERE dispatch='pending') AS pending,
        count(*) FILTER(WHERE job IN ('queued','running','cancel_requested')) AS active,
        count(*) FILTER(WHERE phase='done' AND htf='done') AS finished,
        count(*) FILTER(WHERE phase<>'cancelled' AND htf<>'cancelled' AND (phase='failed' OR htf='failed')) AS failures,
        count(*) FILTER(WHERE phase IN ('pending','throttled','queued','running','cancel_requested')) AS raw_left,
        count(*) FILTER(WHERE htf IN ('waiting_raw','pending','throttled','queued','running')) AS htf_left,
        count(*) FILTER(WHERE htf='failed') AS htf_failed,
        jsonb_build_object('total',count(i.plan_id),'pending',count(*) FILTER(WHERE dispatch='pending'),
            'enqueued',count(*) FILTER(WHERE dispatch='enqueued'),'failed',count(*) FILTER(WHERE dispatch='failed'),
            'cancelled',count(*) FILTER(WHERE dispatch='cancelled')) AS counts,
        jsonb_build_object('pending',count(*) FILTER(WHERE phase='pending'),'throttled',count(*) FILTER(WHERE phase='throttled'),
            'queued',count(*) FILTER(WHERE phase='queued'),'running',count(*) FILTER(WHERE phase='running'),
            'cancel_requested',count(*) FILTER(WHERE phase='cancel_requested'),'done',count(*) FILTER(WHERE phase='done'),
            'failed',count(*) FILTER(WHERE phase='failed'),'cancelled',count(*) FILTER(WHERE phase='cancelled')) AS raw_counts,
        jsonb_build_object('waiting_raw',count(*) FILTER(WHERE htf='waiting_raw'),'pending',count(*) FILTER(WHERE htf='pending'),
            'throttled',count(*) FILTER(WHERE htf='throttled'),'queued',count(*) FILTER(WHERE htf='queued'),
            'running',count(*) FILTER(WHERE htf='running'),'done',count(*) FILTER(WHERE htf='done'),
            'failed',count(*) FILTER(WHERE htf='failed'),'cancelled',count(*) FILTER(WHERE htf='cancelled')) AS htf_counts
    FROM backfill_plans p LEFT JOIN items i ON i.plan_id=p.id
    WHERE $1::int IS NULL OR p.id=$1 GROUP BY p.id
), progress AS (
    SELECT s.*,p.status,p.workflow_version,p.from_ts,p.to_ts,p.created_at,p.updated_at,p.retry_of_plan_id,r.id AS retry,
        CASE WHEN p.status='cancelled' THEN 'cancelled' WHEN finished=total THEN 'done'
             WHEN htf_left>0 THEN CASE WHEN pending=total THEN 'pending' ELSE 'running' END
             WHEN htf_failed>0 THEN 'failed' ELSE 'cancelled' END AS pipeline_status
    FROM stats s JOIN backfill_plans p ON p.id=s.id LEFT JOIN backfill_plans r ON r.retry_of_plan_id=s.id
)
SELECT jsonb_build_object('id',id,'retryOfPlanId',retry_of_plan_id,'retryPlanId',retry,
    'retryEligible',workflow_version=1 AND status='completed' AND pipeline_status='failed' AND failures>0
        AND raw_left=0 AND active=0 AND retry IS NULL,
    'failedInstruments',failures,'fromUnix',extract(epoch FROM from_ts)::bigint,'toUnix',extract(epoch FROM to_ts)::bigint+60,
    'status',status,'counts',counts,'activeJobs',active,
    'pipeline',CASE WHEN workflow_version=1 THEN jsonb_build_object('version',1,'status',pipeline_status,
        'totalInstruments',total,'completedInstruments',finished,'raw',raw_counts,'htf',htf_counts,
        'timeframes',ARRAY['2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M']) END,
    'createdAt',to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
    'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))
FROM progress ORDER BY id DESC
