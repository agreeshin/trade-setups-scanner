CREATE TABLE instrument_watermarks (
    instrument_id integer PRIMARY KEY REFERENCES instruments(id) ON DELETE CASCADE,
    latest_open_time timestamptz,
    latest_received_at timestamptz,
    CONSTRAINT watermark_aligned CHECK (
        latest_open_time IS NULL OR mod(extract(epoch FROM latest_open_time), 60) = 0
    )
);
ALTER TABLE collection_targets
    ADD COLUMN tail_next_ts timestamptz,
    ADD COLUMN tail_initialized boolean NOT NULL DEFAULT false;
