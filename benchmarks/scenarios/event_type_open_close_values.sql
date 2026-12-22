-- ordered: true
SELECT event_type,
       argMin(value, (ts, id)) AS opening_value,
       argMax(value, (ts, id)) AS closing_value
FROM events
GROUP BY event_type
ORDER BY event_type
