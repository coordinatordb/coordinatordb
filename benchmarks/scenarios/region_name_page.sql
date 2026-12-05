-- ordered: true
SELECT id, name
FROM users
WHERE region = 'region_03'
ORDER BY name, id
LIMIT 20
