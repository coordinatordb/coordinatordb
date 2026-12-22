-- ordered: true
SELECT event_type,
       count() AS extreme_events,
       min(value) AS min_val,
       max(value) AS max_val,
       avg(value) AS avg_val
FROM events
WHERE value NOT BETWEEN 100 AND 900
GROUP BY event_type
ORDER BY event_type
