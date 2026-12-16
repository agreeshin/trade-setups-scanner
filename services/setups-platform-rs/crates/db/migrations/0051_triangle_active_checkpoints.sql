-- The small adaptive cursor owns the detector payload, not the research history.
CREATE TABLE triangle_active_checkpoints (
    LIKE triangle_pending_checkpoints INCLUDING CONSTRAINTS INCLUDING INDEXES,
    slot_id bigint NOT NULL,
    FOREIGN KEY (slot_id, instrument_key) REFERENCES adaptive_live_checkpoints(slot_id, instrument_key) ON DELETE CASCADE,
    FOREIGN KEY (generation_id) REFERENCES continuous_generations(id),
    UNIQUE (slot_id, instrument_key)
);
