-- ordered: false
SELECT count() AS event_count
FROM events
WHERE value < 10 OR value >= 990
