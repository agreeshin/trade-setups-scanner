ALTER TABLE chart_workspaces
    ADD COLUMN drawing_defaults jsonb NOT NULL DEFAULT '{}'
        CHECK (jsonb_typeof(drawing_defaults) = 'object'
               AND octet_length(drawing_defaults::text) <= 4096),
    -- Up to 1500 prices: PostgreSQL expands subnormal exponents in jsonb text.
    DROP CONSTRAINT chart_workspaces_drawings_by_instrument_check,
    ADD CONSTRAINT chart_workspaces_drawings_by_instrument_check
        CHECK (jsonb_typeof(drawings_by_instrument) = 'object'
               AND octet_length(drawings_by_instrument::text) <= 786432);
