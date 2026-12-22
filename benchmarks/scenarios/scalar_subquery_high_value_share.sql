-- ordered: true
SELECT
    event_type,
    count() AS high_value_rows,
    avg(value) AS avg_high_value
FROM events
WHERE value > (SELECT avg(value) * 1.5 FROM events WHERE id <= 50000)
GROUP BY event_type
ORDER BY event_type
