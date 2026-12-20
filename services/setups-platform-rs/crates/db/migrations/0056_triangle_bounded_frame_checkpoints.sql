-- Directional fixed live switches from the full canonical-prefix detector to
-- bounded saved-aggregate state. Old FTv1 checkpoints cannot be continued by
-- the new controller and are replaced by a fresh bounded activation.
DELETE FROM triangle_fixed_checkpoints
WHERE algorithm_id IN ('triangles_bullish', 'triangles_bearish');
