-- ordered: true
SELECT id, name
FROM users
ORDER BY abs(toInt64(id) - 4500), id
LIMIT 11
