-- ordered: true
SELECT id, user_id, event_type, value
FROM events
WHERE id IN (101, 10001, 22001, 42001, 69001, 84001, 99001)
ORDER BY id
