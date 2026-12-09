ALTER TABLE study_manual_original_outcomes
    DROP CONSTRAINT study_manual_original_outcomes_kernel_check;
ALTER TABLE study_manual_original_outcomes
    ADD CONSTRAINT study_manual_original_outcomes_kernel_check
    CHECK (kernel IN ('original-manual-close-1', 'original-resistance-manual-close-1'));
