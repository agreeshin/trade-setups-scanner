-- Per-algorithm Telegram image settings. Existing rows keep the historical
-- expectancy-only behavior: expectancy on, candles off, fixed 1m, 260 candles,
-- wait-for-render. NULL visible_indicators means "all indicators of the
-- algorithm"; an empty array is an explicit "none".
ALTER TABLE telegram_routes
    ADD COLUMN image_expectancy boolean NOT NULL DEFAULT true,
    ADD COLUMN image_candles boolean NOT NULL DEFAULT false,
    ADD COLUMN timeframe_mode text NOT NULL DEFAULT 'fixed'
        CHECK (timeframe_mode IN ('fixed','indicator')),
    ADD COLUMN timeframe text NOT NULL DEFAULT '1m'
        CHECK (timeframe IN ('1m','2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M')),
    ADD COLUMN timeframe_source text,
    ADD COLUMN visible_indicators text[],
    ADD COLUMN candle_count integer NOT NULL DEFAULT 260
        CHECK (candle_count BETWEEN 60 AND 1000),
    ADD COLUMN delivery_mode text NOT NULL DEFAULT 'wait'
        CHECK (delivery_mode IN ('wait','edit'));

ALTER TABLE telegram_routes
    ADD CONSTRAINT telegram_routes_timeframe_source_check
    CHECK (
        (timeframe_mode = 'fixed' AND timeframe_source IS NULL)
        OR (timeframe_mode = 'indicator' AND timeframe_source IS NOT NULL AND timeframe_source <> '')
    );

ALTER TABLE telegram_routes
    ADD CONSTRAINT telegram_routes_visible_indicators_check
    CHECK (visible_indicators IS NULL OR cardinality(visible_indicators) <= 32);
