-- Inactive storage primitives only: no admission, controller or legacy cursor changes.
CREATE TABLE resistance_live_states (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id text NOT NULL CHECK(octet_length(owner_id) BETWEEN 1 AND 120),
    lane_key text NOT NULL CHECK(octet_length(lane_key) BETWEEN 1 AND 64),
    instrument_key text NOT NULL CHECK(octet_length(instrument_key) BETWEEN 1 AND 400),
    consumer_id text NOT NULL CHECK(octet_length(consumer_id) BETWEEN 1 AND 128),
    generation_key text NOT NULL CHECK(octet_length(generation_key) BETWEEN 1 AND 80),
    identity jsonb NOT NULL CHECK(jsonb_typeof(identity)='object' AND octet_length(identity::text)<=16384),
    identity_hash text NOT NULL CHECK(identity_hash ~ '^[0-9a-f]{64}$'),
    format_version smallint NOT NULL DEFAULT 1 CHECK(format_version=1),
    sequence bigint NOT NULL CHECK(sequence>0),
    next_open_unix bigint NOT NULL CHECK(next_open_unix>=0 AND next_open_unix%60=0),
    checksum text NOT NULL CHECK(checksum ~ '^[0-9a-f]{64}$'),
    payload bytea,
    retired boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK((retired AND payload IS NULL) OR
          (NOT retired AND payload IS NOT NULL AND octet_length(payload) BETWEEN 1 AND 33554432)),
    UNIQUE(owner_id,lane_key,instrument_key,consumer_id,generation_key),
    UNIQUE(id,owner_id,lane_key,instrument_key,retired)
);

CREATE TABLE resistance_live_references (
    owner_id text NOT NULL,
    lane_key text NOT NULL,
    instrument_key text NOT NULL,
    role text NOT NULL CHECK(role IN ('active','pending')),
    state_id bigint NOT NULL UNIQUE,
    state_retired boolean NOT NULL DEFAULT false CHECK(NOT state_retired),
    PRIMARY KEY(owner_id,lane_key,instrument_key,role),
    FOREIGN KEY(state_id,owner_id,lane_key,instrument_key,state_retired)
        REFERENCES resistance_live_states(id,owner_id,lane_key,instrument_key,retired)
        ON UPDATE RESTRICT ON DELETE RESTRICT
);

CREATE FUNCTION resistance_live_state_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.retired OR ROW(NEW.id,NEW.owner_id,NEW.lane_key,NEW.instrument_key,
        NEW.consumer_id,NEW.generation_key,NEW.identity,NEW.identity_hash,NEW.format_version)
        IS DISTINCT FROM ROW(OLD.id,OLD.owner_id,OLD.lane_key,OLD.instrument_key,
        OLD.consumer_id,OLD.generation_key,OLD.identity,OLD.identity_hash,OLD.format_version) THEN
        RAISE EXCEPTION 'resistance live identity is immutable or retired' USING ERRCODE='23514';
    END IF;
    IF NEW.retired THEN
        IF ROW(NEW.sequence,NEW.next_open_unix,NEW.checksum)
            IS DISTINCT FROM ROW(OLD.sequence,OLD.next_open_unix,OLD.checksum) THEN
            RAISE EXCEPTION 'resistance retirement must retain its last head' USING ERRCODE='23514';
        END IF;
    ELSIF NEW.sequence<>OLD.sequence+1 OR NEW.next_open_unix<OLD.next_open_unix THEN
        RAISE EXCEPTION 'resistance live sequence/cursor regression' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER resistance_live_state_guard BEFORE UPDATE ON resistance_live_states
    FOR EACH ROW EXECUTE FUNCTION resistance_live_state_guard();
