-- ordered: true
SELECT bucket, count() AS row_count, min(value) AS min_value, max(value) AS max_value
FROM (
    SELECT value,
           ntile(50) OVER (
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
    WHERE value >= 750
) AS filtered_buckets
GROUP BY bucket
ORDER BY bucket
