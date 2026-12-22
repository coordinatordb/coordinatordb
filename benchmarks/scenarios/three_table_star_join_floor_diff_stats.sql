-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       sum(abs(e.value - w.v01)) AS total_abs_diff,
       avg(floor(e.value + w.v02)) AS avg_floor_sum
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 850
  AND w.v01 >= 700
GROUP BY u.region
ORDER BY region
