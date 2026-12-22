-- ordered: true
SELECT DISTINCT user_id, event_type
FROM events
WHERE value >= 500
ORDER BY user_id, event_type
LIMIT 500 OFFSET 100
