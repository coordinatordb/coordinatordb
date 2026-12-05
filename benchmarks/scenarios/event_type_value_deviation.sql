-- ordered: true
SELECT event_type, stddevPop(value) AS value_stddev
FROM events
GROUP BY event_type
ORDER BY event_type
