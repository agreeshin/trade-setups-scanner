-- Legacy checkpoints have no independent evidence of their original admission.
ALTER TABLE triangle_fixed_checkpoints
    ADD COLUMN emit_from_open bigint CHECK (emit_from_open % 60 = 0);
