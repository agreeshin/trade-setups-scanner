-- One bounded controller record per fixed instrument. Native detector bytes
-- remain exclusively in resistance_live_states, never duplicated in JSON.
CREATE TABLE resistance_fixed_progress (
    instrument_key text PRIMARY KEY REFERENCES resistance_fixed_sources(instrument_key),
    instrument_id bigint NOT NULL CHECK(instrument_id BETWEEN 1 AND 2147483647),
    owner_id text NOT NULL DEFAULT 'admin' CHECK(owner_id='admin'),
    lane_key text NOT NULL DEFAULT 'fixed' CHECK(lane_key='fixed'),
    revision bigint NOT NULL CHECK(revision>0),
    admission jsonb NOT NULL CHECK(jsonb_typeof(admission)='object' AND octet_length(admission::text)<=4096),
    progress jsonb CHECK(jsonb_typeof(progress)='object' AND octet_length(progress::text)<=4096),
    state_id bigint UNIQUE,
    state_retired boolean NOT NULL DEFAULT false CHECK(NOT state_retired),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK((state_id IS NULL)=(progress IS NULL)),
    FOREIGN KEY(state_id,owner_id,lane_key,instrument_key,state_retired)
        REFERENCES resistance_live_states(id,owner_id,lane_key,instrument_key,retired)
        ON UPDATE RESTRICT ON DELETE RESTRICT
);
