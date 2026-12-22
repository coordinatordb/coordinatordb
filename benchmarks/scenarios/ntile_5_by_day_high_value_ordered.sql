-- ordered: true
SELECT day,
       bucket,
       count() AS row_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM (
    SELECT toDate(ts) AS day,
           value,
           ntile(5) OVER (
               PARTITION BY toDate(ts)
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
    WHERE value >= 750
) AS high_buckets
GROUP BY day, bucket
ORDER BY day, bucket
