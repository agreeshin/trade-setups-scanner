ALTER TABLE backfill_plans
    ADD COLUMN retry_of_plan_id integer UNIQUE REFERENCES backfill_plans(id);
