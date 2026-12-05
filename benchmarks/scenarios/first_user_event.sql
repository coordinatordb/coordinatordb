-- ordered: true
SELECT user_id, min(ts) AS first_event
FROM events
GROUP BY user_id
ORDER BY user_id
