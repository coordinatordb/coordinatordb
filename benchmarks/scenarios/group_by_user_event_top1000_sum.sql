-- ordered: true
SELECT user_id, event_type, count(*) AS events_count, sum(value) AS total_value
FROM events
WHERE value >= 250
GROUP BY user_id, event_type
ORDER BY user_id, event_type
LIMIT 1000
