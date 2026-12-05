-- ordered: true
SELECT event_type, count() AS row_count, avg(value) AS average_value
FROM events
GROUP BY event_type
HAVING count() >= 3000 AND avg(value) >= 500000
ORDER BY event_type
