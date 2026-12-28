INSERT INTO aggregation_heads AS h
    (instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,quote_turnover,
     real_minutes,expected_minutes,data_through_unix,max_minute_unix,quality,provenance)
SELECT instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,quote_turnover,
       real_minutes,expected_minutes,data_through_unix,max_minute_unix,quality,provenance
FROM jsonb_populate_recordset(NULL::aggregation_heads,$1)
ON CONFLICT(instrument_id,timeframe) DO UPDATE SET
    open_time_unix=excluded.open_time_unix,end_time_unix=excluded.end_time_unix,
    open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
    volume=excluded.volume,quote_turnover=excluded.quote_turnover,real_minutes=excluded.real_minutes,
    expected_minutes=excluded.expected_minutes,data_through_unix=excluded.data_through_unix,
    max_minute_unix=excluded.max_minute_unix,quality=excluded.quality,provenance=excluded.provenance,
    revision=nextval('aggregation_generation_seq'),computed_at=clock_timestamp()
WHERE h.open_time_unix<excluded.open_time_unix OR (h.open_time_unix=excluded.open_time_unix
    AND coalesce((h.provenance->>'sourceThroughUnix')::bigint,0)<=$2)
