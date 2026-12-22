-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_combined
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value BETWEEN 800 AND 950
  AND w.v01 BETWEEN 200 AND 500
GROUP BY u.region
ORDER BY region
