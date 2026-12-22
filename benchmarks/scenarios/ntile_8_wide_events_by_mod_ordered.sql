-- ordered: true
SELECT shard,
       bucket,
       count() AS row_count,
       sum(v02) AS total_v02
FROM (
    SELECT id % 16 AS shard,
           v02,
           ntile(8) OVER (
               PARTITION BY id % 16
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM wide_events
    WHERE v01 >= 400
) AS wide_buckets
GROUP BY shard, bucket
ORDER BY shard, bucket
