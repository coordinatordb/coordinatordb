-- ordered: true
SELECT day,
       bucket,
       count() AS row_count,
       min(value) AS min_value,
       max(value) AS max_value
FROM (
    SELECT toDate(ts) AS day,
           value,
           ntile(20) OVER (
               PARTITION BY toDate(ts)
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
    WHERE value >= 500
) AS daily_buckets
GROUP BY day, bucket
ORDER BY day, bucket
