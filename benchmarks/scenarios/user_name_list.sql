-- ordered: false
SELECT id, name
FROM users
WHERE name IN ('user_1', 'user_42', 'user_10000')
