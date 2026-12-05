-- ordered: true
SELECT user_id, argMin(event_type, (ts, id)) AS first_event_type
FROM events
GROUP BY user_id
ORDER BY user_id
