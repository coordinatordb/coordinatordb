-- ordered: true
SELECT toDate(ts) AS day, count() AS row_count, avg(value) AS average_value
FROM events
GROUP BY day
ORDER BY day
