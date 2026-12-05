-- ordered: true
SELECT id, user_id, value
FROM events
WHERE id > 50000
ORDER BY id
LIMIT 100
