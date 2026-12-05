-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toDayOfWeek(ts) >= 6
