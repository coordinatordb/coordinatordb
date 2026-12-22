-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value
FROM events AS e
LEFT JOIN users AS u ON concat('user_', toString(e.user_id)) = u.name
WHERE e.value >= 250
GROUP BY u.region
ORDER BY region
