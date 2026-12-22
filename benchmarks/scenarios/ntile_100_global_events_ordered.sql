-- ordered: true
SELECT bucket,
       count() AS row_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM (
    SELECT value,
           ntile(100) OVER (
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
) AS global_buckets
GROUP BY bucket
ORDER BY bucket
