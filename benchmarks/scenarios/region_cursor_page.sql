-- ordered: true
SELECT region, id, name
FROM users
WHERE region > 'region_07' OR (region = 'region_07' AND id > 9879)
ORDER BY region, id
LIMIT 20
