-- ordered: true
SELECT id, user_id, event_type, value
FROM events
ORDER BY id DESC
LIMIT 100
