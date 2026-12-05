-- ordered: false
SELECT count() AS event_count
FROM events
WHERE user_id BETWEEN 1000 AND 1999
