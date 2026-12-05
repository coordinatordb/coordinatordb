-- ordered: true
SELECT event_type, uniqExact(floor(value / 100)) AS distinct_values
FROM events
GROUP BY event_type
ORDER BY event_type
