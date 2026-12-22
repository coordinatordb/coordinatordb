-- ordered: true
SELECT event_type,
       quantileExactIf(0.5)(value, value >= 500) AS high_p50,
       quantileExactIf(0.9)(value, value >= 500) AS high_p90,
       countIf(value >= 500) AS high_count
FROM events
GROUP BY event_type
ORDER BY event_type
