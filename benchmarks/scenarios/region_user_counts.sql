-- ordered: true
SELECT region, count() AS user_count
FROM users
GROUP BY region
ORDER BY region
