-- ordered: true
SELECT count() AS row_count, min(bucket) AS min_bucket, max(bucket) AS max_bucket, min(value) AS min_value, max(value) AS max_value
FROM (
    SELECT value,
           ntile(10) OVER (
               PARTITION BY toDate(ts)
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
) AS daily_buckets
