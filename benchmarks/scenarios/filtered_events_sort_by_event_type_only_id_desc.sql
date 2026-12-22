-- ordered: true
SELECT id, event_type, user_id, value
FROM events
WHERE value >= 950
ORDER BY event_type DESC, value ASC, id DESC
