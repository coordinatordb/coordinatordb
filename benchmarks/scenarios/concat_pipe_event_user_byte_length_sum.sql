-- ordered: true
SELECT
    event_type,
    CAST(sum(length('id:' || event_type || ':' || CAST(user_id AS VARCHAR))) AS BIGINT) AS total_bytes,
    count(*) AS cnt
FROM events
WHERE value >= 500
GROUP BY event_type
ORDER BY event_type ASC
