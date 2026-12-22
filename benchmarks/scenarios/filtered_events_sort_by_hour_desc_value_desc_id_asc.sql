-- ordered: true
SELECT id, user_id, value
FROM events
WHERE event_type = 'event_02'
ORDER BY user_id % 16 DESC, value DESC, id ASC
