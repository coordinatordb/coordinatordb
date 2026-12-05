-- ordered: true
SELECT toUInt32(floor(value)) AS whole_value, count() AS event_count
FROM events
GROUP BY whole_value
ORDER BY event_count DESC, whole_value
LIMIT 10
