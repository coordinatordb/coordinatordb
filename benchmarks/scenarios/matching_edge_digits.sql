-- ordered: true
SELECT length(name) AS name_length, count() AS user_count
FROM users
WHERE substring(name, 6, 1) = right(name, 1)
GROUP BY name_length
ORDER BY name_length
