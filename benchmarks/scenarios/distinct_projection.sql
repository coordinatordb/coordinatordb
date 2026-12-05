-- ordered: true
SELECT DISTINCT user_id, event_type
FROM events
WHERE value >= 725
ORDER BY user_id, event_type
LIMIT 1000
