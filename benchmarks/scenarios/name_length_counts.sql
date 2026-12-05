-- ordered: true
SELECT length(name) AS name_length, count() AS user_count
FROM users
GROUP BY name_length
ORDER BY name_length
