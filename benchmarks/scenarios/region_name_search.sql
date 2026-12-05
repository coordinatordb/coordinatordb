-- ordered: true
SELECT id, name
FROM users
WHERE region = 'region_07' AND name LIKE '%12%'
ORDER BY id
