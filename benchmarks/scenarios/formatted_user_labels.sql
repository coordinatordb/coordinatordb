-- ordered: true
SELECT id, concat(name, '@', region) AS user_label
FROM users
WHERE id BETWEEN 401 AND 450
ORDER BY id
