-- ordered: false
SELECT count() AS event_count
FROM events
WHERE toDate(ts) = toDate('2024-01-12')
