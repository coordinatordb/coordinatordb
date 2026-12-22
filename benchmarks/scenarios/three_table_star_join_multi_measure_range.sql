-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       min(e.value + w.v01) AS min_sum,
       max(e.value + w.v01) AS max_sum,
       avg(w.v05 - w.v06) AS avg_delta
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 600 AND e.value < 900
GROUP BY u.region
ORDER BY region
