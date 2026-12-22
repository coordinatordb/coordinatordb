-- ordered: true
SELECT event_type, count() AS row_count, avg(value) AS average_value
FROM events
WHERE value > (SELECT avg(value) FROM events)
GROUP BY event_type
ORDER BY event_type
