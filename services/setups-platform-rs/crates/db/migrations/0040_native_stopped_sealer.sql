-- No source inference for previously hand-authored pins. A nonempty old pin
-- table requires explicit evidence migration, not a guessed generation.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM native_stopped_body_pins) THEN
        RAISE EXCEPTION 'native stopped pins require explicit source evidence migration' USING ERRCODE='23514';
    END IF;
END $$;

CREATE TABLE native_stopped_generation_dependencies (
    owner_id text NOT NULL,
    profile_id bigint NOT NULL,
    epoch_revision bigint NOT NULL,
    generation_id bigint NOT NULL REFERENCES continuous_generations(id) ON DELETE RESTRICT,
    PRIMARY KEY(owner_id,profile_id,epoch_revision,generation_id),
    FOREIGN KEY(owner_id,profile_id,epoch_revision)
        REFERENCES native_stopped_predecessors(owner_id,profile_id,epoch_revision) ON DELETE RESTRICT
);
CREATE TRIGGER native_stopped_dependency_immutable BEFORE UPDATE OR DELETE ON native_stopped_generation_dependencies
    FOR EACH ROW EXECUTE FUNCTION native_stopped_manifest_immutable();
ALTER TABLE native_stopped_body_pins ADD COLUMN source_generation_id bigint NOT NULL;
ALTER TABLE native_stopped_body_pins ADD CONSTRAINT native_stopped_pin_source_dependency
    FOREIGN KEY(owner_id,profile_id,first_epoch_revision,source_generation_id)
    REFERENCES native_stopped_generation_dependencies(owner_id,profile_id,epoch_revision,generation_id) ON DELETE RESTRICT;
