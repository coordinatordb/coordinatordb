-- ordered: true
SELECT
    event_type,
    CAST(user_id % 16 AS BIGINT) - 8 AS offset_bucket,
    count(*) AS cnt,
    sum(value) AS total_val
FROM events
GROUP BY event_type, offset_bucket
ORDER BY event_type ASC, offset_bucket ASC
LIMIT 100
