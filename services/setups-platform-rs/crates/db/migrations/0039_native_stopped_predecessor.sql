-- Dormant evidence/retention storage only. No admission, tags or data backfill.
CREATE TABLE native_stopped_predecessors (
    owner_id text NOT NULL CHECK(octet_length(owner_id) BETWEEN 1 AND 120),
    profile_id bigint NOT NULL REFERENCES adaptive_profiles(id) ON DELETE RESTRICT,
    epoch_revision bigint NOT NULL CHECK(epoch_revision>0),
    authority_revision bigint NOT NULL CHECK(authority_revision>=epoch_revision),
    target_generation_id bigint NOT NULL REFERENCES continuous_generations(id) ON DELETE RESTRICT,
    dormant_generation_id bigint REFERENCES continuous_generations(id) ON DELETE RESTRICT,
    manifest_hash text NOT NULL UNIQUE CHECK(manifest_hash ~ '^[0-9a-f]{64}$'),
    scope_count integer NOT NULL CHECK(scope_count BETWEEN 1 AND 4000),
    body_count integer NOT NULL CHECK(body_count BETWEEN 0 AND 8192),
    proof jsonb NOT NULL CHECK(octet_length(proof::text)<=16777216),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(owner_id,profile_id,epoch_revision),
    CHECK(CASE WHEN jsonb_typeof(proof)='object'
        AND jsonb_typeof(proof->'keys')='array' AND jsonb_typeof(proof->'bodies')='array'
        THEN coalesce(proof->'version'='1'::jsonb,false)
            AND jsonb_array_length(proof->'keys')=scope_count
            AND jsonb_array_length(proof->'bodies')=body_count
        ELSE false END)
);

CREATE FUNCTION native_stopped_manifest_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'native stopped predecessor evidence is immutable' USING ERRCODE='23514';
END $$;
CREATE TRIGGER native_stopped_manifest_immutable BEFORE UPDATE OR DELETE ON native_stopped_predecessors
    FOR EACH ROW EXECUTE FUNCTION native_stopped_manifest_immutable();

-- One retention pin per detached body, not another active/pending role. The
-- existing composite FK prevents retirement/payload loss while the pin exists.
CREATE TABLE native_stopped_body_pins (
    state_id bigint PRIMARY KEY,
    owner_id text NOT NULL,
    profile_id bigint NOT NULL REFERENCES adaptive_profiles(id) ON DELETE RESTRICT,
    lane_key text NOT NULL CHECK(lane_key='adaptive:'||profile_id::text),
    instrument_key text NOT NULL CHECK(octet_length(instrument_key) BETWEEN 1 AND 400),
    first_epoch_revision bigint NOT NULL,
    state_retired boolean NOT NULL DEFAULT false CHECK(NOT state_retired),
    FOREIGN KEY(owner_id,profile_id,first_epoch_revision)
        REFERENCES native_stopped_predecessors(owner_id,profile_id,epoch_revision) ON DELETE RESTRICT,
    FOREIGN KEY(state_id,owner_id,lane_key,instrument_key,state_retired)
        REFERENCES resistance_live_states(id,owner_id,lane_key,instrument_key,retired)
        ON UPDATE RESTRICT ON DELETE RESTRICT
);
