-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       min(e.value + w.v01) AS min_combined,
       max(e.value + w.v01) AS max_combined,
       avg(e.value - w.v02) AS avg_diff
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 800
  AND w.v01 >= 600
GROUP BY u.region
ORDER BY region
