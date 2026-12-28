INSERT INTO instrument_watermarks(instrument_id,latest_open_time,latest_received_at)
SELECT i.id,c.open_time,c.ingested_at FROM (
    SELECT id FROM instruments WHERE id=ANY($1) AND NOT EXISTS
        (SELECT 1 FROM instrument_watermarks w WHERE w.instrument_id=instruments.id) OFFSET 0
) i LEFT JOIN LATERAL (SELECT open_time,ingested_at FROM candles
    WHERE instrument_id=i.id ORDER BY open_time DESC LIMIT 1) c ON true
ORDER BY i.id ON CONFLICT (instrument_id) DO NOTHING
