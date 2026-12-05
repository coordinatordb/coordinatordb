-- ordered: true
SELECT region, count() AS user_count
FROM users
WHERE endsWith(name, right(region, 1))
GROUP BY region
ORDER BY region
