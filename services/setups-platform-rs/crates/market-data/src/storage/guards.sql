-- Keep causal bounds numeric: a valid client bound can exceed PostgreSQL's date range.
WITH requested AS (
    SELECT "instrumentId" AS id, "fromUnix" AS lo, "toUnix" AS hi,
           previous->>'epoch' AS epoch, (previous->>'revision')::numeric AS revision
    FROM jsonb_to_recordset($1) AS g("instrumentId" integer, "fromUnix" numeric, "toUnix" numeric, previous jsonb)
)
SELECT g.id, coalesce(s.epoch::text,''), coalesce(h.revision::text,''),
       s.epoch IS NOT NULL AND h.ready IS TRUE AND changes.entries = h.revision - h.pruned_through_revision,
       CASE WHEN g.revision IS NULL THEN false
            WHEN g.epoch = s.epoch::text AND g.revision BETWEEN h.pruned_through_revision AND h.revision
            THEN coalesce(changes.overlap,false) END
FROM requested g
LEFT JOIN candle_source_identity s ON s.id=1
LEFT JOIN candle_insert_heads h ON h.instrument_id=g.id
CROSS JOIN LATERAL (
    SELECT count(*) AS entries, bool_or(j.revision > g.revision AND g.lo < g.hi
        AND extract(epoch FROM j.from_ts) < g.hi AND extract(epoch FROM j.to_ts) > g.lo) AS overlap
    FROM candle_insert_journal j WHERE j.instrument_id=g.id AND h.ready
        AND h.revision - h.pruned_through_revision BETWEEN 0 AND 1024
        AND j.revision > h.pruned_through_revision AND j.revision <= h.revision
) changes
