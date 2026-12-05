-- ordered: true
SELECT id, user_id, value
FROM events
WHERE event_type = 'event_07'
ORDER BY id
LIMIT 20 OFFSET 100
