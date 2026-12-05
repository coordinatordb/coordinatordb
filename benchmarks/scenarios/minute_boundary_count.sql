-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toSecond(ts) = 0
