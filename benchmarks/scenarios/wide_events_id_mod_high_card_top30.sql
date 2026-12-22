-- ordered: true
SELECT id % 100000 AS bucket,
       count() AS row_count,
       sum(v02) AS sum_v02,
       avg(v03) AS avg_v03
FROM wide_events
WHERE v01 >= 700
GROUP BY bucket
ORDER BY sum_v02 DESC, bucket ASC
LIMIT 30
