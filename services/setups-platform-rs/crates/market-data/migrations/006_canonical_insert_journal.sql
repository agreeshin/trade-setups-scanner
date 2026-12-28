CREATE TABLE candle_source_identity (
    id integer PRIMARY KEY CHECK (id = 1), epoch uuid NOT NULL
);
INSERT INTO candle_source_identity (id, epoch) VALUES (1, gen_random_uuid());

CREATE TABLE candle_insert_heads (
    instrument_id integer PRIMARY KEY REFERENCES instruments(id) ON DELETE CASCADE,
    revision bigint NOT NULL DEFAULT 0,
    pruned_through_revision bigint NOT NULL DEFAULT 0,
    ready boolean NOT NULL DEFAULT true,
    CHECK (pruned_through_revision >= 0 AND revision >= pruned_through_revision)
);
INSERT INTO candle_insert_heads (instrument_id) SELECT id FROM instruments;
CREATE TABLE candle_insert_journal (
    instrument_id integer NOT NULL REFERENCES candle_insert_heads(instrument_id) ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision > 0),
    from_ts timestamptz NOT NULL,
    to_ts timestamptz NOT NULL,
    PRIMARY KEY (instrument_id, revision), CHECK (from_ts < to_ts)
);

CREATE FUNCTION initialize_candle_insert_head() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      INSERT INTO candle_insert_heads (instrument_id) VALUES (NEW.id);
      RETURN NEW;
    END
  $$;
CREATE TRIGGER instrument_candle_insert_head AFTER INSERT ON instruments
    FOR EACH ROW EXECUTE FUNCTION initialize_candle_insert_head();
