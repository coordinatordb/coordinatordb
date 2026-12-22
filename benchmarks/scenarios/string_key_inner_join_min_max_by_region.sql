-- ordered: true
SELECT u.region AS region, count() AS row_count, min(e.value) AS min_value, max(e.value) AS max_value, avg(e.value) AS average_value
FROM events AS e
INNER JOIN users AS u ON concat('user_', toString(e.user_id)) = u.name
WHERE e.value >= 200
GROUP BY u.region
ORDER BY region
