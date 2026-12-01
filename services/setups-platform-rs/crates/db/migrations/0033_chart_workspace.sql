-- Personal chart presentation only. Instrument IDs are external catalog keys;
-- this table deliberately has no collection/cart/runtime triggers or cascades.
CREATE TABLE chart_workspaces (
    owner_id text PRIMARY KEY CHECK(octet_length(owner_id) BETWEEN 1 AND 120),
    revision bigint NOT NULL DEFAULT 0 CHECK(revision BETWEEN 0 AND 9007199254740991),
    selected_instrument_id bigint CHECK(selected_instrument_id BETWEEN 1 AND 9007199254740991),
    pins jsonb NOT NULL DEFAULT '[]' CHECK(jsonb_typeof(pins)='array' AND jsonb_array_length(pins)<=100 AND octet_length(pins::text)<=16384),
    views jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(views)='object' AND octet_length(views::text)<=262144),
    -- v1 indicator instances are global to the user, not per instrument. This
    -- unshipped migration includes defaults for rows inserted by older clients.
    -- Compact application/client JSON stays capped at 8192 bytes. PostgreSQL
    -- jsonb::text expands exponent-form doubles, so its separate canonical-text
    -- ceiling is 32768 bytes, including eight instances with subnormal levels.
    indicators jsonb NOT NULL DEFAULT '[]' CHECK(jsonb_typeof(indicators)='array' AND jsonb_array_length(indicators)<=8 AND octet_length(indicators::text)<=32768),
    -- One quarter of chart height, matching the initial RSI pane in the UI.
    rsi_panel_ratio double precision NOT NULL DEFAULT 0.25 CHECK(rsi_panel_ratio BETWEEN 0.15 AND 0.5)
);
