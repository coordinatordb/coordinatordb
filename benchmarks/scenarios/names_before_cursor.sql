-- ordered: true
SELECT id, name
FROM users
WHERE name < 'user_500'
ORDER BY name DESC, id DESC
LIMIT 10
