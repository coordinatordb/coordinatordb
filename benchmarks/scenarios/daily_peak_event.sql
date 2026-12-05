-- ordered: true
SELECT toDate(ts) AS day, argMax(id, (value, id)) AS peak_event_id
FROM events
GROUP BY day
ORDER BY day
