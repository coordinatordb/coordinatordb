-- ordered: true
SELECT e.user_id AS user_id,
       count(*) AS matched_rows,
       sum(e.value + w.v01) AS total_combined
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 850 AND w.v01 >= 400
GROUP BY e.user_id
ORDER BY e.user_id ASC
LIMIT 100
