-- ordered: true
SELECT id, ts, event_type, value
FROM events
WHERE value >= 945
ORDER BY event_type ASC, ts DESC, id ASC
