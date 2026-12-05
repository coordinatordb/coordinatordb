-- ordered: false
SELECT count() AS user_count
FROM users
WHERE name NOT LIKE '%0%'
