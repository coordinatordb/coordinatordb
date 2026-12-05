-- ordered: false
SELECT count() AS event_count
FROM events
WHERE value BETWEEN 425 AND 475
