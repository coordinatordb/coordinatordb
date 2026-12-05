-- ordered: true
SELECT toDate(ts) AS day, dateDiff('second', min(ts), max(ts)) AS span_seconds
FROM events
GROUP BY day
ORDER BY day
