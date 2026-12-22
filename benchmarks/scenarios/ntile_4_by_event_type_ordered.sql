-- ordered: true
SELECT event_type,
       bucket,
       count() AS row_count,
       avg(value) AS avg_value
FROM (
    SELECT event_type,
           value,
           ntile(4) OVER (
               PARTITION BY event_type
               ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS bucket
    FROM events
) AS typed_buckets
GROUP BY event_type, bucket
ORDER BY event_type, bucket
