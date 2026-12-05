-- ordered: true
SELECT user_id, count() AS event_count
FROM events
WHERE user_id = 42 OR user_id = 314 OR user_id = 2718 OR user_id = 9001
GROUP BY user_id
ORDER BY user_id
