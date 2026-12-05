-- ordered: true
SELECT id, name
FROM users
ORDER BY reverse(name), id
LIMIT 20
