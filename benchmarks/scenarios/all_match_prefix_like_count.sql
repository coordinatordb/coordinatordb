-- ordered: true
SELECT count() AS cnt
FROM events
WHERE event_type LIKE 'event_%'
