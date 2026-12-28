-- Compare exact numerics, but retain decimal strings in both diagnostic records.
WITH observations AS (
    SELECT (v->>'instrument_id')::integer AS id, (v->>'open_time')::timestamptz AS at,
           v - 'instrument_id' - 'open_time' AS incoming, ord
    FROM jsonb_array_elements($1) WITH ORDINALITY AS k(v, ord)
), matched AS (
    SELECT k.*, c.open, c.high, c.low, c.close, c.volume, c.quote_turnover,
           ARRAY[k.incoming->>'open', k.incoming->>'high', k.incoming->>'low',
                 k.incoming->>'close', k.incoming->>'volume', k.incoming->>'quote_turnover']::numeric[] AS offered
    FROM observations k JOIN candles c ON c.instrument_id = k.id AND c.open_time = k.at
), differences AS (
    -- Like Map.set: first position, last spelling for an equivalent observation.
    SELECT DISTINCT ON (id, at, offered) *, min(ord) OVER (PARTITION BY id, at, offered) AS first_ord
    FROM matched WHERE offered <> ARRAY[open, high, low, close, volume, quote_turnover]
    ORDER BY id, at, offered, ord DESC
), recorded AS (
    INSERT INTO candle_conflicts(instrument_id, open_time, existing_record, incoming_record)
    SELECT id, at, jsonb_build_object('open', open::text, 'high', high::text, 'low', low::text,
               'close', close::text, 'volume', volume::text, 'quote_turnover', quote_turnover::text), incoming
    FROM differences ORDER BY id, at, first_ord
    ON CONFLICT ON CONSTRAINT candle_conflicts_unique DO NOTHING
)
SELECT (SELECT count(*) FROM matched), (SELECT count(*) FROM differences)
