-- ordered: true
SELECT event_type, sumIf(value, toDayOfWeek(ts) >= 6) AS weekend_total
FROM events
GROUP BY event_type
ORDER BY event_type
