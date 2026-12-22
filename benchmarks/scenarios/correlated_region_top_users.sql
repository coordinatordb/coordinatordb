-- ordered: true
SELECT u.region AS region, e.user_id AS user_id, count() AS event_count, sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 750
GROUP BY u.region, e.user_id
HAVING count() >= 200
ORDER BY total_value DESC, e.user_id ASC
LIMIT 25
