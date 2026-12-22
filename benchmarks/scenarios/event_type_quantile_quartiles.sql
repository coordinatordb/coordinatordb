-- ordered: true
SELECT event_type,
       quantileExact(0.25)(value) AS q25,
       quantileExact(0.5)(value) AS q50,
       quantileExact(0.75)(value) AS q75,
       quantileExact(0.95)(value) AS q95
FROM events
GROUP BY event_type
ORDER BY event_type
