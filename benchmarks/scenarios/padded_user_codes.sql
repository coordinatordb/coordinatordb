-- ordered: true
SELECT leftPad(toString(id), 5, '0') AS user_code, region
FROM users
ORDER BY user_code DESC, id
LIMIT 20
