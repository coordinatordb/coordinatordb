-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       sum(e.value + w.v01) AS total_combined
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 700
  AND u.region != 'us-west'
  AND w.v01 >= 600
GROUP BY u.region
ORDER BY region
