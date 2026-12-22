-- ordered: true
SELECT u.region AS region, e.user_id AS user_id, avg(e.value) AS average_value, count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, e.user_id
HAVING avg(e.value) >= 505.0
ORDER BY average_value DESC, e.user_id ASC
LIMIT 25
