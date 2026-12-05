-- ordered: false
SELECT count() AS event_count
FROM events
WHERE event_type LIKE '%event%'
