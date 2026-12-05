-- ordered: true
SELECT toDate(ts) AS day, uniqExact(value) AS distinct_values
FROM events
GROUP BY day
ORDER BY day
