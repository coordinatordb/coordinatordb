-- ordered: true
SELECT id, toDate(ts) AS day, user_id, value
FROM events
WHERE event_type = 'event_09'
ORDER BY day ASC, user_id ASC, id ASC
