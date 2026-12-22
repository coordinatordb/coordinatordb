-- ordered: true
SELECT event_type, count() AS row_count, sum(value) AS total_value
FROM events
WHERE (user_id, event_type) IN (
    SELECT user_id, event_type
    FROM events
    WHERE id <= 30000 AND value >= 950
)
GROUP BY event_type
ORDER BY event_type
