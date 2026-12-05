-- ordered: true
SELECT toDate(ts) AS day, quantileExact(0.5)(value) AS median_value
FROM events
GROUP BY day
ORDER BY day
