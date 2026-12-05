-- ordered: true
SELECT user_id, count() AS event_count, sum(value) AS total_value
FROM events
WHERE value >= 505
GROUP BY user_id
ORDER BY event_count DESC, user_id ASC
LIMIT 100
