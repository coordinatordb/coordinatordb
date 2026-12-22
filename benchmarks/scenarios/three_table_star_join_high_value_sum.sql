-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       sum(e.value - w.v01) AS net_diff,
       max(e.value) AS max_val,
       min(w.v19) AS min_v19
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 900
GROUP BY u.region
ORDER BY region
