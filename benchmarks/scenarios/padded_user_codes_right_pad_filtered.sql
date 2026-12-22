-- ordered: true
SELECT rightPad(toString(id), 7, '_') AS code, region
FROM users
WHERE id % 3 = 0
ORDER BY code DESC, id ASC
LIMIT 20
