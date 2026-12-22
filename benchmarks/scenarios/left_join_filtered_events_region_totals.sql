-- ordered: true
SELECT u.region AS region,
       count() AS row_count,
       sum(e.value) AS total_value,
       avg(e.value) AS avg_value
FROM events AS e
LEFT JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY u.region
ORDER BY region
