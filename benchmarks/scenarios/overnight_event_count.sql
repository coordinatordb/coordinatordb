-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toHour(ts) >= 22 OR toHour(ts) < 6
