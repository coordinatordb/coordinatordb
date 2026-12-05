-- ordered: true
SELECT region, min(name) AS first_name, max(name) AS last_name
FROM users
GROUP BY region
ORDER BY region
