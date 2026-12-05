-- ordered: false
SELECT count() AS user_count
FROM users
WHERE endsWith(name, right(region, 1))
