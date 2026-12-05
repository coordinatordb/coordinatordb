-- ordered: true
SELECT event_type, uniqExact(toUInt32(round(value * 1000))) AS distinct_values
FROM events
GROUP BY event_type
ORDER BY event_type
