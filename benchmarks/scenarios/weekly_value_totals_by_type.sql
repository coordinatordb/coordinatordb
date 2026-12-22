-- ordered: true
SELECT toStartOfWeek(ts, 1) AS week_start,
       event_type,
       count() AS event_count,
       avg(value) AS avg_value
FROM events
GROUP BY week_start, event_type
ORDER BY week_start, event_type
