-- ordered: true
SELECT CAST(floor(v01 / 100.0) AS BIGINT) AS bucket,
       count(*) AS row_count,
       avg(v02 - v03) AS avg_diff,
       max(v04) AS max_v04
FROM wide_events
GROUP BY bucket
ORDER BY bucket
