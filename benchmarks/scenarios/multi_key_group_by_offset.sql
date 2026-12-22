-- ordered: true
SELECT
    event_type,
    user_id,
    count() AS row_count,
    avg(value) AS average_value,
    max(value) AS max_value
FROM events
GROUP BY event_type, user_id
ORDER BY event_type, user_id
LIMIT 500 OFFSET 250
