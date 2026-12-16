-- Historical rows without a figure retain one reserved key per minute. Do not
-- rewrite their details or require a fabricated figure on unrelated updates.
DROP INDEX live_setups_identity_unique;
CREATE UNIQUE INDEX live_setups_identity_unique ON live_setups
    (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time)
    WHERE adaptive_slot_id IS NULL AND algorithm_id NOT IN ('triangles_bullish','triangles_bearish');

CREATE UNIQUE INDEX live_setups_triangle_identity_unique ON live_setups
    (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time,
     (COALESCE(details #>> '{figure,id}', '')))
    WHERE adaptive_slot_id IS NULL AND algorithm_id IN ('triangles_bullish','triangles_bearish');
