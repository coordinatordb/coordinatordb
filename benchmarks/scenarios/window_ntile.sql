-- ordered: true
SELECT event_type, bucket, count() AS row_count, sum(id) AS id_sum
FROM (
    SELECT id, event_type, ntile(4) OVER (
        PARTITION BY event_type ORDER BY id
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS bucket
    FROM events
) AS bucketed_events
GROUP BY event_type, bucket
ORDER BY event_type, bucket
