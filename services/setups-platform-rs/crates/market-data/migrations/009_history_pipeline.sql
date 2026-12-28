-- Existing plans must not trigger a new HTF backfill on upgrade.
ALTER TABLE backfill_plans
    ADD COLUMN workflow_version integer NOT NULL DEFAULT 0,
    ADD COLUMN idempotency_key text,
    ADD COLUMN request_hash text;
CREATE UNIQUE INDEX backfill_plans_request_key ON backfill_plans(requested_by,idempotency_key)
    WHERE idempotency_key IS NOT NULL;
ALTER TABLE backfill_plan_items
    ADD COLUMN raw_ready boolean NOT NULL DEFAULT false,
    ADD COLUMN aggregation_job_id uuid,
    ADD COLUMN aggregation_status text NOT NULL DEFAULT 'waiting_raw',
    ADD COLUMN aggregation_error text;
CREATE INDEX backfill_plan_items_aggregation_pending ON backfill_plan_items(updated_at,plan_id,instrument_id)
    WHERE aggregation_job_id IS NULL AND aggregation_status IN ('waiting_raw','pending','throttled');
