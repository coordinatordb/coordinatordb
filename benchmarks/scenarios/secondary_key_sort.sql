-- ordered: true
SELECT id, user_id, value
FROM events
WHERE event_type = 'event_07'
ORDER BY value DESC, id ASC
