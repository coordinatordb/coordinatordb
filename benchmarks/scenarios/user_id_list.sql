-- ordered: true
SELECT user_id, count() AS event_count
FROM events
WHERE user_id IN (42, 314, 2718, 9001)
GROUP BY user_id
ORDER BY user_id
