-- ordered: true
SELECT user_id, count() AS event_count, sum(value) AS total_value
FROM events_view
WHERE id BETWEEN 1001 AND 20000
GROUP BY user_id
ORDER BY user_id
LIMIT 100
