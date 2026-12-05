-- ordered: true
SELECT region, argMin(name, (length(name), name)) AS shortest_name
FROM users
GROUP BY region
ORDER BY region
