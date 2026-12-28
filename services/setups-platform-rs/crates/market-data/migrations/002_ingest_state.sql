CREATE TABLE service_state (
    key text PRIMARY KEY,
    value jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE backfill_jobs (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id integer NOT NULL REFERENCES instruments(id),
    from_ts timestamptz NOT NULL,
    to_ts timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    checkpoint_ts timestamptz,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    requested_by text[] NOT NULL DEFAULT '{}'
);
CREATE INDEX backfill_jobs_instrument_status_idx ON backfill_jobs (instrument_id, status);

CREATE TABLE collection_targets (
    instrument_id integer PRIMARY KEY REFERENCES instruments(id),
    enabled boolean NOT NULL DEFAULT false,
    last_collected_ts timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);
