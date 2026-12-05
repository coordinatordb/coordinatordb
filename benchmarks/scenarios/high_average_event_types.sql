-- ordered: true
SELECT event_type, avg(value) AS mean_value
FROM events
GROUP BY event_type
HAVING avg(value) > 500
ORDER BY event_type
