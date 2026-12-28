INSERT INTO aggregated_candles AS c
    (instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,quote_turnover,
     real_minutes,expected_minutes,data_through_unix,max_minute_unix,quality,provenance)
SELECT instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,quote_turnover,
       real_minutes,expected_minutes,data_through_unix,max_minute_unix,quality,provenance
FROM jsonb_populate_recordset(NULL::aggregated_candles,$1)
ON CONFLICT(instrument_id,timeframe,open_time_unix) DO UPDATE SET
    end_time_unix=excluded.end_time_unix,open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
    volume=excluded.volume,quote_turnover=excluded.quote_turnover,real_minutes=excluded.real_minutes,
    expected_minutes=excluded.expected_minutes,data_through_unix=excluded.data_through_unix,
    max_minute_unix=excluded.max_minute_unix,quality=excluded.quality,provenance=excluded.provenance,
    revision=nextval('aggregation_generation_seq'),computed_at=clock_timestamp()
WHERE (excluded.end_time_unix <= $2 OR (c.real_minutes<=excluded.real_minutes AND
       coalesce((c.provenance->>'sourceThroughUnix')::bigint,0)<=$2))
AND (c.end_time_unix,c.open,c.high,c.low,c.close,c.volume,c.quote_turnover,c.real_minutes,c.expected_minutes,
     c.data_through_unix,c.max_minute_unix,c.quality,c.provenance-'{jobId,sourceGeneration,sourceThroughUnix}'::text[])
IS DISTINCT FROM
    (excluded.end_time_unix,excluded.open,excluded.high,excluded.low,excluded.close,excluded.volume,excluded.quote_turnover,
     excluded.real_minutes,excluded.expected_minutes,excluded.data_through_unix,excluded.max_minute_unix,excluded.quality,
     excluded.provenance-'{jobId,sourceGeneration,sourceThroughUnix}'::text[])
