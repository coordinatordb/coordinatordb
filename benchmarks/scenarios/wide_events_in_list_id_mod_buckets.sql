-- ordered: true
SELECT id % 16 AS shard,
       count() AS row_count,
       avg(v03) AS avg_v03,
       sum(v04) AS sum_v04
FROM wide_events
WHERE v01 BETWEEN 200 AND 800
  AND v02 BETWEEN 300 AND 700
GROUP BY shard
ORDER BY shard
