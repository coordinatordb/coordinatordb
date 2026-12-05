-- ordered: true
SELECT toDate(ts) AS day, max(value) AS peak_value
FROM events
GROUP BY day
ORDER BY day
