-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_combined
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 950
  AND u.id NOT IN (
      SELECT user_id FROM events WHERE value >= 999.8
  )
GROUP BY u.region
ORDER BY region
