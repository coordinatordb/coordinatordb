-- ordered: true
SELECT u.region AS region,
       count() AS row_count,
       min(e.value) AS min_val,
       max(e.value) AS max_val,
       avg(e.value) AS avg_val
FROM events AS e
LEFT JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 500
GROUP BY u.region
ORDER BY region
