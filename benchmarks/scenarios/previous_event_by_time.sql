-- ordered: true
SELECT id, ts, value
FROM events
WHERE ts < toDateTime('2024-01-15 12:00:00')
ORDER BY ts DESC, id DESC
LIMIT 1
