-- ordered: true
SELECT region, min(id) AS first_id, max(id) AS last_id
FROM users
GROUP BY region
ORDER BY region
