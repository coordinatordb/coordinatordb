-- ordered: true
SELECT region, countIf(length(name) <= 7) AS short_names
FROM users
GROUP BY region
ORDER BY region
