-- ordered: false
SELECT count() AS event_count
FROM events
WHERE right(event_type, 2) = '37'
