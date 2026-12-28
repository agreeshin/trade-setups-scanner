CREATE TABLE gap_verifications (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id integer NOT NULL,
    from_ts timestamptz NOT NULL,
    to_ts timestamptz NOT NULL,
    kind text NOT NULL DEFAULT 'no_trade',
    source text NOT NULL,
    verified_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX gap_verifications_instrument_idx ON gap_verifications (instrument_id, from_ts, to_ts);

CREATE TABLE gap_repair_jobs (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id integer NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    gaps_processed integer NOT NULL DEFAULT 0,
    filled_minutes integer NOT NULL DEFAULT 0,
    verified_minutes integer NOT NULL DEFAULT 0,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
