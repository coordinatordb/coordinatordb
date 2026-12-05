-- ordered: true
SELECT event_type, count() AS distinct_values
FROM (
    SELECT DISTINCT event_type, value
    FROM events
) AS type_values
GROUP BY event_type
ORDER BY event_type
