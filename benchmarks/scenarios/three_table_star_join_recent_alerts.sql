-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value - w.v10) AS avg_gap
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.ts >= toDateTime('2024-01-20 00:00:00')
  AND e.value >= 850
GROUP BY u.region
ORDER BY region
