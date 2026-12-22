-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value, avg(e.value) AS average_value
FROM events AS e
RIGHT JOIN users AS u ON concat('user_', toString(e.user_id)) = u.name
WHERE u.id <= 60000
GROUP BY u.region
ORDER BY region
