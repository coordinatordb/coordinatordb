-- ordered: true
SELECT u.region AS region, count() AS row_count, avg(e.value) AS average_value
FROM users AS u
LEFT JOIN events AS e ON concat('user_', toString(e.user_id)) = u.name
GROUP BY u.region
ORDER BY region
