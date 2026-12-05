-- ordered: true
SELECT event_type, min(ts) AS first_event, max(ts) AS last_event
FROM events
GROUP BY event_type
ORDER BY event_type
