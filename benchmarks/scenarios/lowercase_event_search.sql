-- ordered: false
SELECT count() AS event_count
FROM events
WHERE position(lower(event_type), 't_0') > 0
