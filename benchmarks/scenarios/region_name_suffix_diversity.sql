-- ordered: true
SELECT region, uniqExact(right(name, 2)) AS suffix_count
FROM users
GROUP BY region
ORDER BY region
