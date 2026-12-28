SELECT jsonb_build_object(
    'instrumentId',i.id,'exchange',e.code,'category',i.category,'symbol',i.symbol,'status',i.status,
    'firstMinuteUnix',floor(extract(epoch FROM s.first_minute))::bigint,
    'lastMinuteUnix',floor(extract(epoch FROM s.last_minute))::bigint,
    'totalCandles',s.total_candles,'verifiedMinutes',s.verified_minutes,
    'missingMinutes',CASE WHEN s.total_candles IS NOT NULL THEN
        greatest(0,round(extract(epoch FROM (s.last_minute-s.first_minute))/60)::bigint+1-s.total_candles) END,
    'summaryUpdatedAt',to_char(s.updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
    'summaryRevision',s.source_revision::text,'sourceRevision',h.revision::text,
    'summaryStatus',CASE WHEN s.instrument_id IS NULL OR h.instrument_id IS NULL OR NOT h.ready THEN 'unavailable'
        WHEN s.total_candles IS NULL THEN 'building'
        WHEN NOT s.build_complete OR s.source_revision IS DISTINCT FROM h.revision THEN 'stale'
        ELSE 'fresh' END)
FROM instruments i JOIN exchanges e ON e.id=i.exchange_id
LEFT JOIN coverage_summaries s ON s.instrument_id=i.id
LEFT JOIN candle_insert_heads h ON h.instrument_id=i.id
ORDER BY i.symbol
