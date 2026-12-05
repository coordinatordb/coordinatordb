-- ordered: true
SELECT event_type, user_id, count() AS row_count, sum(value) AS total_value
FROM events
GROUP BY event_type, user_id
ORDER BY event_type, user_id
LIMIT 1000
