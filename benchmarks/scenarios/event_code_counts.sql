-- ordered: true
SELECT event_type AS code, count() AS event_count
FROM events
GROUP BY event_type
ORDER BY code
