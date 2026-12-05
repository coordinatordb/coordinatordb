-- ordered: true
SELECT event_type, avg(abs(value - 500)) AS mean_distance
FROM events
GROUP BY event_type
ORDER BY event_type
