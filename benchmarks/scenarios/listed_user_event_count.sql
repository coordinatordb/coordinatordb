-- ordered: false
SELECT count() AS event_count
FROM events
WHERE user_id IN (42, 314, 2718, 9001)
