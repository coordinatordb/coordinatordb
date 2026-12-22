-- ordered: true
SELECT id % 100000 AS bucket,
       count() AS row_count,
       min(v02) AS min_v02,
       max(v02) AS max_v02,
       max(v03) - min(v03) AS spread_v03
FROM wide_events
WHERE v01 >= 600
GROUP BY bucket
ORDER BY spread_v03 DESC, bucket ASC
LIMIT 30
