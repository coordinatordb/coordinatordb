-- ordered: true
SELECT id, name
FROM users
ORDER BY length(name) DESC, id
LIMIT 20
