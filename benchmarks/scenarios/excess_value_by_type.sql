-- ordered: true
SELECT event_type, sumIf(value - 900, value > 900) AS total_excess
FROM events
GROUP BY event_type
ORDER BY event_type
