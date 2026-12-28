WITH points AS MATERIALIZED (
    SELECT extract(epoch FROM open_time)::bigint AS minute
    FROM candles WHERE instrument_id=$1
      AND open_time >= to_timestamp($2::bigint) AND open_time < to_timestamp($3::bigint)
      AND mod(extract(epoch FROM open_time),60)=0
), ordered AS (
    SELECT minute, lag(minute) OVER (ORDER BY minute) AS previous FROM points
), summary AS (
    SELECT count(*) AS present, count(*) FILTER (WHERE minute < $4) AS warmup,
           coalesce(max(minute)+60,$2) AS tail FROM points
), gaps AS (
    SELECT coalesce(previous+60,$2) AS lo, minute AS hi
    FROM ordered WHERE minute > coalesce(previous+60,$2)
    UNION ALL SELECT tail,$3 FROM summary WHERE tail < $3
), page AS (
    SELECT lo,hi FROM gaps ORDER BY lo LIMIT $5 OFFSET $6
), verified AS (
    SELECT coalesce(sum(floor(extract(epoch FROM
        (least(to_ts,to_timestamp($3-60))-greatest(from_ts,to_timestamp($2))))/60)+1),0)::bigint AS n
    FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade'
      AND from_ts <= to_timestamp($3-60) AND to_ts >= to_timestamp($2)
)
SELECT present,warmup,n,(SELECT count(*) FROM gaps),
       coalesce((SELECT jsonb_agg(jsonb_build_object('fromUnix',lo,'toUnix',hi) ORDER BY lo) FROM page),'[]'::jsonb),
       statement_timestamp()
FROM summary CROSS JOIN verified WHERE EXISTS (SELECT 1 FROM instruments WHERE id=$1)
