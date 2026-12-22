-- ordered: true
SELECT id, user_id, value
FROM events
WHERE event_type = 'event_03'
ORDER BY value ASC, id DESC
