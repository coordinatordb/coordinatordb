-- ordered: true
SELECT id, toDate(ts) AS day, value
FROM events
WHERE event_type = 'event_05'
ORDER BY day DESC, value DESC, id ASC
