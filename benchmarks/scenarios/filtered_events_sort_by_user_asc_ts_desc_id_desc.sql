-- ordered: true
SELECT id, ts, user_id, value
FROM events
WHERE event_type = 'event_14'
ORDER BY user_id ASC, ts DESC, id DESC
