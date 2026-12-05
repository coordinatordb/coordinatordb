-- ordered: true
SELECT id, ts, event_type
FROM events
WHERE user_id = 18
ORDER BY ts DESC, id
LIMIT 10
