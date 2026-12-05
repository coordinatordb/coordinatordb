-- ordered: false
SELECT count() AS user_count
FROM users
WHERE right(name, 1) = right(region, 1)
