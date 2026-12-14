ALTER TABLE chart_workspaces
    ADD COLUMN zoom_timeframe text NOT NULL DEFAULT '1m'
        CHECK (zoom_timeframe IN ('1m','2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M')),
    -- jsonb text expands exponents in up to 1000 finite price coordinates.
    ADD COLUMN drawings_by_instrument jsonb NOT NULL DEFAULT '{}'
        CHECK (jsonb_typeof(drawings_by_instrument) = 'object'
               AND octet_length(drawings_by_instrument::text) <= 524288);
