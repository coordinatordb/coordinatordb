-- ordered: false
SELECT count() AS event_count
FROM events
WHERE event_type IN ('event_02', 'event_11', 'event_24')
