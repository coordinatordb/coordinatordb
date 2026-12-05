-- ordered: true
SELECT id, ts, event_type
FROM events
ORDER BY ts DESC, id
LIMIT 100
