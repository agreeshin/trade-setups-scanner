-- Additive native original archive namespace; no historical rows are rewritten.
ALTER TABLE study_original_outcomes DROP CONSTRAINT study_original_outcomes_kernel_check;
ALTER TABLE study_original_outcomes ADD CONSTRAINT study_original_outcomes_kernel_check
    CHECK (kernel IN ('original-historical-close-1','original-resistance-continuous-close-1'));
