-- ordered: true
SELECT name
FROM users
WHERE startsWith(name, 'user_42')
ORDER BY name
LIMIT 20
