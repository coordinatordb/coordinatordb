-- ordered: true
SELECT name, id, region
FROM users
WHERE region IN ('region_03', 'region_07')
ORDER BY name, id
LIMIT 30
