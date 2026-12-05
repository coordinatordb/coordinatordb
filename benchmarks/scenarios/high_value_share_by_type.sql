-- ordered: true
SELECT event_type, countIf(value >= 900) / count() AS high_value_share
FROM events
GROUP BY event_type
ORDER BY event_type
