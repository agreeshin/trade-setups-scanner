-- 0061 used triangle versions for every algorithm. Repair profile rows in
-- place: settings are no longer authoritative for Stop, edits or deletion.
ALTER TABLE fixed_live_profiles DROP CONSTRAINT fixed_live_profiles_algorithm_version_check;

-- Frozen defaults for the two 1.1.1 decoders. Legacy settings overlaid only
-- the specified fields. A missing plan is WATCH, not a legacy publication.
UPDATE fixed_live_profiles
SET algorithm_version = '1.1.1',
    params = '{"windowMinutes":5,"baselineLongDays":30,"baselineShortDays":7,
               "volumeMultiplier":"3","cooldownMinutes":5,"maxGapPercent":"1",
               "maxConsecutiveGapMinutes":5,"requiredRecentMinutes":10}'::jsonb
             || CASE WHEN algorithm_id = 'price_volume_spike' THEN '{"priceGrowthPct":"12"}'::jsonb
                     ELSE '{"priceDropPct":"12"}'::jsonb END || params,
    fixed_analytics = coalesce(fixed_analytics, jsonb_build_object(
        'direction', CASE WHEN algorithm_id = 'price_volume_spike' THEN 'short' ELSE 'long' END,
        'tpPct', null, 'slPct', null, 'timeShiftMinutes', 0, 'priceChangePct', null))
WHERE algorithm_id IN ('price_volume_spike', 'price_drop_volume_spike');

UPDATE fixed_live_profiles SET algorithm_version = '1.0.0' WHERE algorithm_id = 'resistance_short';

ALTER TABLE fixed_live_profiles ADD CONSTRAINT fixed_live_profiles_algorithm_version_check CHECK (
    CASE algorithm_id
        WHEN 'price_volume_spike' THEN algorithm_version = '1.1.1'
        WHEN 'price_drop_volume_spike' THEN algorithm_version = '1.1.1'
        WHEN 'resistance_short' THEN algorithm_version = '1.0.0'
        ELSE algorithm_version IN ('1', '2')
    END
);
