-- ordered: true
SELECT toDate(e.ts) AS day, avg(abs(e.value - w.v10)) AS mean_gap
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
GROUP BY day
ORDER BY day
