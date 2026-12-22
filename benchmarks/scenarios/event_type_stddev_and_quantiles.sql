-- ordered: true
SELECT event_type,
       avg(value) AS avg_val,
       stddevPop(value) AS sd_val,
       quantileExact(0.5)(value) AS p50,
       quantileExact(0.95)(value) AS p95
FROM events
GROUP BY event_type
ORDER BY event_type
