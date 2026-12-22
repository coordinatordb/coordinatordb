-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value, avg(e.value) AS average_value
FROM users AS u
LEFT JOIN (
    SELECT user_id, value
    FROM events
    WHERE value >= 500
) AS e ON concat('user_', toString(e.user_id)) = u.name
GROUP BY u.region
ORDER BY region
