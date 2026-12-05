-- ordered: true
SELECT DISTINCT region, length(name) AS name_length
FROM users
ORDER BY region, name_length
