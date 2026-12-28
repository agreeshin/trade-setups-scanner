WITH changed AS (
    INSERT INTO aggregation_targets(instrument_id,timeframe,enabled)
    SELECT id,frame,$2 FROM unnest($1::int[]) AS id
    CROSS JOIN unnest(ARRAY['2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M']) AS frame
    ON CONFLICT(instrument_id,timeframe) DO UPDATE SET enabled=excluded.enabled,
        revision=nextval('aggregation_generation_seq'),updated_at=statement_timestamp()
    WHERE aggregation_targets.enabled IS DISTINCT FROM excluded.enabled
    RETURNING instrument_id
), cancelled AS (
    UPDATE aggregation_jobs SET status='cancelled',lease_token=NULL,lease_until=NULL,updated_at=statement_timestamp()
    WHERE status IN ('queued','running') AND (
        (kind='live' AND instrument_id IN (SELECT instrument_id FROM changed)) OR
        (NOT $2 AND kind='history' AND idempotency_key LIKE 'live-warmup:window:%' AND instrument_id=ANY($1))
    ) RETURNING id
), locked AS MATERIALIZED (
    SELECT job_id FROM aggregation_fences WHERE job_id IN (SELECT id FROM cancelled)
    ORDER BY instrument_id,job_id FOR UPDATE
)
DELETE FROM aggregation_fences WHERE job_id IN (SELECT job_id FROM locked)
