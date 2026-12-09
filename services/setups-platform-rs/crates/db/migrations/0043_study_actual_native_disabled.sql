ALTER TABLE study_actual_continuous DROP CONSTRAINT IF EXISTS study_actual_continuous_algorithm_id_check;
ALTER TABLE study_actual_continuous ADD CONSTRAINT study_actual_continuous_algorithm_id_check
    CHECK (algorithm_id IN ('price_volume_spike','price_drop_volume_spike','resistance_short'));
ALTER TABLE study_actual_continuous ADD CONSTRAINT study_actual_continuous_native_disabled
    CHECK (algorithm_id <> 'resistance_short' OR NOT enabled);
