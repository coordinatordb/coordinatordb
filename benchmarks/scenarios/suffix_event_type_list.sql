-- ordered: false
SELECT count() AS event_count
FROM events
WHERE event_type IN ('event_07', 'event_17', 'event_27')
