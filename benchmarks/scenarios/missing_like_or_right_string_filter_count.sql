-- ordered: true
SELECT count() AS cnt
FROM events
WHERE event_type LIKE '%99' OR right(event_type, 2) = '88'
