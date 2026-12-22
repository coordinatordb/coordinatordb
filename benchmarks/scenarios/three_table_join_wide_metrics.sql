-- ordered: true
SELECT
    u.region AS region,
    count() AS row_count,
    avg(w.v05) AS average_v05,
    max(w.v10) AS max_v10
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 850 AND w.v05 < 750
GROUP BY u.region
ORDER BY region
