-- ordered: true
SELECT event_type, ts, id
FROM events
WHERE id BETWEEN 1 AND 128
ORDER BY event_type, ts DESC, id
LIMIT 40
