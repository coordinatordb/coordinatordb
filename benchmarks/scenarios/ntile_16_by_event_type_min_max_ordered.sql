-- ordered: true
SELECT event_type, bucket, count() AS row_count, min(value) AS min_value, max(value) AS max_value
FROM (
    SELECT event_type, value,
           ntile(16) OVER (
               PARTITION BY event_type
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
) AS type_buckets
GROUP BY event_type, bucket
ORDER BY event_type, bucket
