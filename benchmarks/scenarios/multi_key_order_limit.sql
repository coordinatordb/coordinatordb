-- ordered: true
SELECT id, user_id, event_type, value
FROM events
ORDER BY event_type ASC, value DESC, id ASC
LIMIT 1000
