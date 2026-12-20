ALTER TABLE triangle_fixed_checkpoints
    DROP CONSTRAINT triangle_fixed_checkpoints_algorithm_version_check,
    ADD CONSTRAINT triangle_fixed_checkpoints_algorithm_version_check
        CHECK (algorithm_version IN ('1', '2'));
