-- Preserve slot-wide deduplication across generations. Directional triangles
-- can retest distinct figures on the same minute, just as in fixed live.
DROP INDEX live_setups_adaptive_identity_unique;
CREATE UNIQUE INDEX live_setups_adaptive_identity_unique ON live_setups
    (adaptive_slot_id, exchange_code, category, symbol, open_time)
    WHERE adaptive_slot_id IS NOT NULL AND algorithm_id NOT IN ('triangles_bullish','triangles_bearish');

CREATE UNIQUE INDEX live_setups_adaptive_triangle_identity_unique ON live_setups
    (adaptive_slot_id, exchange_code, category, symbol, open_time,
     (COALESCE(details #>> '{figure,id}', '')))
    WHERE adaptive_slot_id IS NOT NULL AND algorithm_id IN ('triangles_bullish','triangles_bearish');
