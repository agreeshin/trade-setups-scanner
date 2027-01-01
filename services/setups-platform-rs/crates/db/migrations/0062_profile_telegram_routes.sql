-- Per-profile Telegram routes (decision 77, 1 January 2027). A profile without
-- a row inherits the algorithm route exactly as before. A row is the complete
-- route for that profile: the same channel registry, mode and image settings as
-- telegram_routes, plus an explicit "do not send" switch. Adaptive and manual
-- profiles share adaptive_profiles; fixed profiles live in fixed_live_profiles.
CREATE TABLE profile_telegram_routes (
    owner_id text NOT NULL,
    live_profile_id bigint REFERENCES adaptive_profiles(id) ON DELETE CASCADE,
    fixed_profile_id bigint REFERENCES fixed_live_profiles(id) ON DELETE CASCADE,
    channel_ids text[] NOT NULL DEFAULT '{}' CHECK (cardinality(channel_ids) <= 128),
    mode text NOT NULL DEFAULT 'immediate' CHECK (mode IN ('confirmed', 'immediate')),
    image_expectancy boolean NOT NULL DEFAULT true,
    image_candles boolean NOT NULL DEFAULT false,
    timeframe_mode text NOT NULL DEFAULT 'fixed'
        CHECK (timeframe_mode IN ('fixed', 'indicator')),
    timeframe text NOT NULL DEFAULT '1m'
        CHECK (timeframe IN ('1m','2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M')),
    timeframe_source text,
    visible_indicators text[],
    candle_count integer NOT NULL DEFAULT 260
        CHECK (candle_count BETWEEN 60 AND 1000),
    delivery_mode text NOT NULL DEFAULT 'wait'
        CHECK (delivery_mode IN ('wait', 'edit')),
    enabled boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((live_profile_id IS NOT NULL) <> (fixed_profile_id IS NOT NULL)),
    CHECK (
        (timeframe_mode = 'fixed' AND timeframe_source IS NULL)
        OR (timeframe_mode = 'indicator' AND timeframe_source IS NOT NULL AND timeframe_source <> '')
    ),
    CHECK (visible_indicators IS NULL OR cardinality(visible_indicators) <= 32)
);
CREATE UNIQUE INDEX profile_telegram_routes_live_unique
    ON profile_telegram_routes (live_profile_id) WHERE live_profile_id IS NOT NULL;
CREATE UNIQUE INDEX profile_telegram_routes_fixed_unique
    ON profile_telegram_routes (fixed_profile_id) WHERE fixed_profile_id IS NOT NULL;

-- Queue rows remember which fixed profile produced the setup so every later
-- fence (lease renewal, edit permission, image settings) resolves the same
-- effective route. Adaptive/manual rows already carry the profile in slot_id.
ALTER TABLE telegram_delivery_outbox
    ADD COLUMN fixed_profile_id bigint REFERENCES fixed_live_profiles(id) ON DELETE SET NULL;
ALTER TABLE telegram_edit_outbox
    ADD COLUMN fixed_profile_id bigint REFERENCES fixed_live_profiles(id) ON DELETE SET NULL;
UPDATE telegram_delivery_outbox o SET fixed_profile_id = s.fixed_profile_id
    FROM live_setups s WHERE s.id = o.setup_id AND s.fixed_profile_id IS NOT NULL;
UPDATE telegram_edit_outbox e SET fixed_profile_id = s.fixed_profile_id
    FROM live_setups s WHERE s.id = e.setup_id AND s.fixed_profile_id IS NOT NULL;

-- Effective route: the profile override when present, otherwise the algorithm
-- route. `overridden` tells the UI/API which branch answered.
CREATE FUNCTION telegram_effective_route(
    p_owner text, p_algorithm text, p_live_profile bigint, p_fixed_profile bigint
) RETURNS TABLE (
    channel_ids text[], mode text, image_expectancy boolean, image_candles boolean,
    timeframe_mode text, timeframe text, timeframe_source text, visible_indicators text[],
    candle_count integer, delivery_mode text, enabled boolean, overridden boolean
) LANGUAGE sql STABLE AS $$
    SELECT r.channel_ids, r.mode, r.image_expectancy, r.image_candles, r.timeframe_mode,
           r.timeframe, r.timeframe_source, r.visible_indicators, r.candle_count,
           r.delivery_mode, r.enabled, true
    FROM profile_telegram_routes r
    WHERE r.owner_id = p_owner
      AND ((p_live_profile IS NOT NULL AND r.live_profile_id = p_live_profile)
        OR (p_fixed_profile IS NOT NULL AND r.fixed_profile_id = p_fixed_profile))
    UNION ALL
    SELECT r.channel_ids, r.mode, r.image_expectancy, r.image_candles, r.timeframe_mode,
           r.timeframe, r.timeframe_source, r.visible_indicators, r.candle_count,
           r.delivery_mode, true, false
    FROM telegram_routes r
    WHERE r.owner_id = p_owner AND r.algorithm_id = p_algorithm
      AND NOT EXISTS (
          SELECT 1 FROM profile_telegram_routes o
          WHERE o.owner_id = p_owner
            AND ((p_live_profile IS NOT NULL AND o.live_profile_id = p_live_profile)
              OR (p_fixed_profile IS NOT NULL AND o.fixed_profile_id = p_fixed_profile)))
    LIMIT 1
$$;

-- A queued row may still be sent only while its channel belongs to the
-- effective route of its profile (or algorithm) and that route is enabled.
CREATE FUNCTION telegram_route_allows(
    p_owner text, p_algorithm text, p_live_profile bigint, p_fixed_profile bigint, p_channel text
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM telegram_effective_route(p_owner, p_algorithm, p_live_profile, p_fixed_profile) r
        WHERE r.enabled AND p_channel = ANY (r.channel_ids))
$$;

DROP VIEW telegram_allowed_edits;
CREATE VIEW telegram_allowed_edits AS
SELECT e.id FROM telegram_edit_outbox e
JOIN telegram_relay_config c ON c.id=1 AND c.enabled AND c.revision=e.settings_revision
    AND c.endpoint_url=e.endpoint_url
WHERE telegram_route_allows(e.owner_id, e.algorithm_id, e.slot_id, e.fixed_profile_id, e.channel_id);
