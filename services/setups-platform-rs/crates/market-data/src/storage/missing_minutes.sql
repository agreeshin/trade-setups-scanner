WITH markers AS (
    SELECT coalesce(range_agg(tstzrange(greatest(from_ts,$2),least(to_ts,$3)+interval '1 minute','[)')),
                    '{}'::tstzmultirange) AS spans
    FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade' AND from_ts<=$3 AND to_ts>=$2
), real AS (
    SELECT count(*) FILTER (WHERE NOT (spans @> open_time)) AS outside_markers
    FROM candles CROSS JOIN markers WHERE instrument_id=$1 AND open_time BETWEEN $2 AND $3
)
SELECT (extract(epoch FROM ($3::timestamptz-$2::timestamptz))/60+1-outside_markers-
    (SELECT coalesce(sum(extract(epoch FROM (upper(r)-lower(r)))/60),0) FROM markers,LATERAL unnest(spans) r))::bigint
FROM real
