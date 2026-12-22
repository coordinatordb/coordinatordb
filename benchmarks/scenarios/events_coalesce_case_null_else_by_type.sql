-- ordered: true
SELECT event_type,
       count(*) AS cnt,
       avg(coalesce(
           CASE WHEN value >= 200 THEN value ELSE NULL END,
           200.0
       )) AS floored_avg
FROM events
GROUP BY event_type
ORDER BY event_type ASC
