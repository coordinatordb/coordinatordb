-- ordered: true
SELECT id, value
FROM events
WHERE event_type = 'event_12' AND value >= 950
ORDER BY id
LIMIT 100
