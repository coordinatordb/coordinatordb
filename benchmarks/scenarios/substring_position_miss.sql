-- ordered: false
SELECT count() AS event_count
FROM events
WHERE position(event_type, 'error') > 0
