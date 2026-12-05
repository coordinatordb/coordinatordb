-- ordered: true
SELECT toDate(ts) AS day
FROM events
GROUP BY day
HAVING uniqExact(event_type) = 32
ORDER BY day
