-- ordered: true
SELECT event_type,
       avg(coalesce(CASE WHEN value < 200 THEN NULL ELSE value END, 200.0)) AS floored_avg,
       sum(coalesce(CASE WHEN value < 200 THEN NULL ELSE value END, 200.0)) AS floored_sum
FROM events
GROUP BY event_type
ORDER BY event_type
