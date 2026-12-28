CREATE TABLE backfill_plans (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    from_ts timestamptz NOT NULL,
    to_ts timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'active',
    requested_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE backfill_plan_items (
    plan_id integer NOT NULL REFERENCES backfill_plans(id),
    instrument_id integer NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    job_id integer,
    error text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT backfill_plan_items_pk PRIMARY KEY (plan_id, instrument_id)
);
CREATE INDEX backfill_plan_items_plan_status_idx ON backfill_plan_items (plan_id, status);
