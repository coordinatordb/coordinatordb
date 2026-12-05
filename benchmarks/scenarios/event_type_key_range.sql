-- ordered: false
SELECT count() AS event_count
FROM events
WHERE id BETWEEN 1001 AND 2000 AND event_type = 'event_07'
