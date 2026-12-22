-- ordered: true
SELECT
    u.region AS region,
    count() AS row_count,
    sum(w.v12) AS total_v12,
    min(w.v03) AS min_v03
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 950 AND w.v04 >= 200
GROUP BY u.region
ORDER BY region
