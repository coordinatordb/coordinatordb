-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value, avg(e.value) AS avg_value
FROM users AS u
LEFT JOIN events AS e ON e.user_id = u.id
GROUP BY u.region
ORDER BY region
