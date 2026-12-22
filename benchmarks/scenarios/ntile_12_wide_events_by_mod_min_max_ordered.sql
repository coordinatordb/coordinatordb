-- ordered: true
SELECT shard, bucket, count() AS row_count, min(v02) AS min_v02, max(v02) AS max_v02
FROM (
    SELECT id % 16 AS shard, v02,
           ntile(12) OVER (
               PARTITION BY id % 16
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM wide_events
) AS wide_buckets
GROUP BY shard, bucket
ORDER BY shard, bucket
