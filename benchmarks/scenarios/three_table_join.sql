-- ordered: true
SELECT u.region AS region, count() AS row_count, avg(w.v05) AS average_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 890 AND w.v09 < 800
GROUP BY u.region
ORDER BY region
