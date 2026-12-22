-- ordered: true
SELECT toDate(e.ts) AS day,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_combined
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 800 AND w.v01 >= 500
GROUP BY day
ORDER BY day
