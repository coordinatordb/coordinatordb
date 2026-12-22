-- ordered: true
SELECT u.region AS region, count() AS row_count, avg(e.value) AS average_value
FROM events AS e
RIGHT JOIN users AS u ON e.user_id = u.id
GROUP BY u.region
ORDER BY region
