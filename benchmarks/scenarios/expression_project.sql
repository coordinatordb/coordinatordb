-- ordered: true
SELECT id, value * 2 + 1 AS score, concat(event_type, '_', toString(user_id)) AS label
FROM events
WHERE id <= 1000
ORDER BY id
