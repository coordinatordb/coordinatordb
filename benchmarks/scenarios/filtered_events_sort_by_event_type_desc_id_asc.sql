-- ordered: true
SELECT id, event_type, value
FROM events
WHERE value >= 940
ORDER BY event_type DESC, id ASC
