-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE u.id % 4 = 0
GROUP BY region
ORDER BY region
