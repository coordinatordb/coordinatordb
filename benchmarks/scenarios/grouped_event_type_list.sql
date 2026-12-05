-- ordered: true
SELECT event_type
FROM events
GROUP BY event_type
ORDER BY event_type
