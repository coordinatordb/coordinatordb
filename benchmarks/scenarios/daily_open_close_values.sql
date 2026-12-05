-- ordered: true
SELECT toDate(ts) AS day,
       argMin(value, (ts, id)) AS opening_value,
       argMax(value, (ts, id)) AS closing_value
FROM events
GROUP BY day
ORDER BY day
