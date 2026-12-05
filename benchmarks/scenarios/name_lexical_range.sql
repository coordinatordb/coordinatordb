-- ordered: false
SELECT count() AS user_count
FROM users
WHERE name >= 'user_2' AND name < 'user_4'
