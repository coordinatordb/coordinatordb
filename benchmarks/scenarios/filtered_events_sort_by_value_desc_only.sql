-- ordered: true
SELECT id, user_id, value
FROM events
WHERE value >= 930
ORDER BY id DESC
