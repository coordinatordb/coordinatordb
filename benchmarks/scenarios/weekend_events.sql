-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toDayOfWeek(ts) IN (6, 7)
