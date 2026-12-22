-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       sum(e.value + w.v01) AS total_combined,
       avg(w.v10) AS avg_v10
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 500
  AND u.region IN ('region_01', 'region_02', 'region_03', 'region_04')
  AND w.v01 >= 500
GROUP BY u.region
ORDER BY region
