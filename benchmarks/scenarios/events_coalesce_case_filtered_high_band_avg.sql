-- ordered: true
SELECT event_type,
       count(*) AS cnt,
       avg(coalesce(
           CASE WHEN value > 800 THEN NULL ELSE value END,
           800.0
       )) AS capped_avg
FROM events
WHERE value >= 200
GROUP BY event_type
ORDER BY event_type ASC
