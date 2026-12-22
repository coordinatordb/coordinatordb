-- ordered: true
SELECT
    event_type,
    user_id % 32 AS bucket,
    count(*) AS cnt,
    avg(value) AS avg_val
FROM events
GROUP BY event_type, bucket
ORDER BY event_type ASC, bucket ASC
LIMIT 100
