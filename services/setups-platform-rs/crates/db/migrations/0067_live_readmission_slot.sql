-- A manual live slot can exist without any continuous research process.
ALTER TABLE continuous_slots ADD CONSTRAINT continuous_slots_live_identity
    UNIQUE (id, owner_id, algorithm_id);
ALTER TABLE continuous_live_readmissions
    DROP CONSTRAINT continuous_live_readmissions_owner_id_algorithm_id_fkey,
    DROP CONSTRAINT continuous_live_readmissions_slot_id_fkey,
    ADD CONSTRAINT continuous_live_readmissions_slot_identity
        FOREIGN KEY (slot_id, owner_id, algorithm_id) REFERENCES continuous_slots(id, owner_id, algorithm_id);
