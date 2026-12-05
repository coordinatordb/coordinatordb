-- ordered: true
SELECT event_type, quantileExact(0.75)(value) - quantileExact(0.25)(value) AS interquartile_range
FROM events
GROUP BY event_type
ORDER BY event_type
