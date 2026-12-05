-- ordered: true
SELECT event_type, count(DISTINCT user_id) AS user_count
FROM events
GROUP BY event_type
ORDER BY event_type
