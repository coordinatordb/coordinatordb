-- ordered: true
SELECT region, max(length(name)) AS longest_name_length
FROM users
GROUP BY region
HAVING max(length(name)) >= 10
ORDER BY region
