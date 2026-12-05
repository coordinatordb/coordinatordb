-- ordered: true
SELECT splitByChar('_', region)[2] AS region_code, count() AS user_count
FROM users
GROUP BY region_code
ORDER BY region_code
