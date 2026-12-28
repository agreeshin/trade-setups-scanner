WITH raw AS (
    SELECT i.plan_id,i.status AS dispatch,i.aggregation_status,p.status AS plan_status,
        i.instrument_id,i.job_id,i.aggregation_job_id,a.cursor_unix,
        coalesce(r.error,i.error) AS raw_error,i.aggregation_error,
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
)
