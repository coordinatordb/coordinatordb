-- ordered: true
SELECT id, user_id, value
FROM events
WHERE event_type = 'event_11'
ORDER BY user_id DESC, value DESC, id ASC
