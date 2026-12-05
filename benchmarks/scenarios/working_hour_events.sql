-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toHour(ts) BETWEEN 9 AND 16
