WITH candidate AS (
    SELECT j.id FROM aggregation_jobs j
    JOIN collection_targets c USING(instrument_id)
    LEFT JOIN instrument_watermarks w USING(instrument_id)
    WHERE j.kind='live' AND c.enabled
      /* fresh_prefix */
      AND $1::boolean = (coalesce(j.checkpoint#>>'{live,phase}','fresh')='fresh'
          AND coalesce(extract(epoch FROM w.latest_open_time)::bigint+60,j.cursor_unix)-j.cursor_unix <= $2::bigint)
      AND ($1 OR (j.checkpoint#>>'{live,admitted}')::boolean)
      AND ((j.status='running' AND j.lease_until<now()) OR
           (j.status='queued' AND (j.not_before<=now() OR
            (($1 OR j.error IS DISTINCT FROM 'waiting_history_memory') AND (
                EXISTS(SELECT FROM aggregation_dirty d WHERE d.instrument_id=j.instrument_id
                    AND d.spans && int8multirange(int8range(j.cursor_unix,greatest(j.cursor_unix,$3::bigint))))
                OR (j.error IS NULL AND j.cursor_unix<$3
                    AND w.latest_open_time>=to_timestamp(j.cursor_unix)
                    AND j.checkpoint#>>'{live,phase}'='fresh')
                OR EXISTS(SELECT FROM aggregation_fences f WHERE f.job_id=j.id AND f.generation IS DISTINCT FROM j.source_generation)
                OR EXISTS(SELECT FROM aggregation_heads h WHERE h.instrument_id=j.instrument_id
                    AND h.timeframe=ANY(j.timeframes) AND h.end_time_unix<=$4::bigint)
            )))))
    ORDER BY j.updated_at,j.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
)
UPDATE aggregation_jobs j SET status='running',lease_token=gen_random_uuid(),error=NULL,
    lease_until=now()+$5::int*interval '1 millisecond',updated_at=now()
FROM candidate c WHERE j.id=c.id
RETURNING j.id::text,j.lease_token::text,instrument_id,timeframes,from_unix,to_unix,effective_from_unix,
    effective_to_unix,cursor_unix,checkpoint,source_epoch::text,source_generation,idempotency_key,$1 AS fresh
