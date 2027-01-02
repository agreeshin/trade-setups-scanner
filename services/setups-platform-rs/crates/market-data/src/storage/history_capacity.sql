WITH derived AS (
    SELECT count(*) AS pending,
        coalesce(sum(greatest(0,(CASE WHEN kind='live' THEN (checkpoint->'live'->>'goalUnix')::bigint
            ELSE effective_to_unix END)-cursor_unix)/60),0) AS minutes
    FROM aggregation_jobs WHERE status IN ('queued','running') AND (kind IN ('history','repair')
        OR (kind='live' AND coalesce((checkpoint->'live'->>'admitted')::boolean,false)))
), raw AS (
    SELECT coalesce(sum((greatest(0,extract(epoch FROM (to_ts-from_ts))/60)+1)*512+4096),0) AS bytes
    FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested')
)
SELECT CASE
    WHEN pending >= $3::bigint-$4::bigint OR $2::bigint > $5::bigint
        OR pg_database_size(current_database())+raw.bytes+(derived.minutes+$2)*512+$7::bigint > $6::bigint
        THEN 'aggregation_capacity'
    WHEN $3>1 AND pending=$3-1 AND EXISTS (
        SELECT FROM aggregation_jobs j JOIN collection_targets c USING(instrument_id)
        LEFT JOIN instrument_watermarks w USING(instrument_id)
        WHERE c.enabled AND j.kind='live' AND j.status='queued'
            AND NOT coalesce((checkpoint->'live'->>'admitted')::boolean,false)
            AND (checkpoint->'live'->>'phase'<>'fresh' OR
                extract(epoch FROM w.latest_open_time)+60-j.cursor_unix>greatest(120,$9::bigint*60))
    ) THEN 'aggregation_capacity'
    WHEN EXISTS (SELECT FROM aggregation_targets WHERE instrument_id=$1::int) THEN NULL
    WHEN (SELECT count(DISTINCT instrument_id) FROM aggregation_targets)>=$8::bigint THEN 'target_limit'
END FROM derived,raw
