-- Run after migrations with writers stopped and the market-data schema first
-- in search_path. Keep optional tuning out of the shared Kysely ledger.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT set_config('search_path', quote_ident(current_schema()), true);

CREATE INDEX IF NOT EXISTS aggregation_live_order
    ON aggregation_jobs (updated_at, id) WHERE kind = 'live';
CREATE STATISTICS IF NOT EXISTS aggregation_live_phase_stats
    ON (coalesce(checkpoint #>> '{live,phase}', 'fresh')) FROM aggregation_jobs;
ANALYZE aggregation_jobs;
COMMIT;

-- Optional removal in the same schema with writers stopped:
-- DROP STATISTICS IF EXISTS aggregation_live_phase_stats;
-- DROP INDEX IF EXISTS aggregation_live_order;
