-- ordered: true
SELECT id, event_type, user_id, value
FROM events
WHERE value >= 950
ORDER BY event_type ASC, value DESC, id ASC
