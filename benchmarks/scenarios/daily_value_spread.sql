-- ordered: true
SELECT toDate(ts) AS day, max(value) - min(value) AS value_spread
FROM events
GROUP BY day
ORDER BY day
