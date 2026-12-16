-- Immutable detector state at the generation's first closed-minute anchor.
CREATE TABLE triangle_pending_checkpoints (
    generation_id bigint NOT NULL REFERENCES continuous_generations(id) ON DELETE CASCADE,
    instrument_id bigint NOT NULL CHECK (instrument_id > 0),
    instrument_key text NOT NULL CHECK (octet_length(instrument_key) BETWEEN 1 AND 400),
    source jsonb NOT NULL CHECK (jsonb_typeof(source) = 'object' AND octet_length(source::text) <= 4096),
    cursor_at bigint NOT NULL CHECK (cursor_at >= 0 AND cursor_at % 60 = 0),
    body bytea NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 33554432),
    PRIMARY KEY (generation_id, instrument_id),
    UNIQUE (generation_id, instrument_key)
);
