-- ordered: true
SELECT toDate(ts) AS day, event_type AS code, count() AS event_count
FROM events
GROUP BY day, code
ORDER BY day, code
