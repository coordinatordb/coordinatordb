-- ordered: false
SELECT count() AS event_count
FROM events
WHERE endsWith(event_type, '37')
