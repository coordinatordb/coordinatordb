-- ordered: true
SELECT id, ts, event_type
FROM events
WHERE user_id = 18 AND ts >= toDateTime('2024-01-10 00:00:00')
ORDER BY ts, id
LIMIT 1
