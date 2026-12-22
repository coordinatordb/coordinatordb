-- ordered: true
SELECT u.region AS region,
       count() AS row_count,
       sum(e.value) AS total_value,
       avg(e.value) AS avg_value
FROM users AS u
RIGHT JOIN events AS e ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY u.region
ORDER BY region
