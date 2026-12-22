-- ordered: true
SELECT id % 32768 AS bucket,
       count() AS row_count,
       sum(v02) AS sum_v02,
       max(v03) AS max_v03,
       min(v04) AS min_v04
FROM wide_events
WHERE v01 >= 600
GROUP BY bucket
ORDER BY row_count DESC, bucket ASC
LIMIT 30
