-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_comb,
       min(w.v07) AS min_v07,
       max(w.v15) AS max_v15
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value BETWEEN 880 AND 950
GROUP BY u.region
ORDER BY region
