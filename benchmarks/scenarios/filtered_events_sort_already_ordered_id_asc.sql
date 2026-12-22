-- ordered: true
SELECT id, user_id, event_type, value
FROM events
WHERE value >= 930
ORDER BY id ASC
