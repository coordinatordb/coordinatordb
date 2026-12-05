-- ordered: true
SELECT id, ts, user_id, event_type, value
FROM events
ORDER BY id
LIMIT 100000
