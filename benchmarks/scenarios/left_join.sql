-- ordered: true
SELECT u.region AS region, count() AS row_count, avg(e.value) AS average_value
FROM users AS u
LEFT JOIN events AS e ON e.user_id = u.id
GROUP BY region
ORDER BY region
