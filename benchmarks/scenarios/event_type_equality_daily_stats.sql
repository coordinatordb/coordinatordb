-- ordered: true
SELECT toDate(ts) AS day,
       count() AS event_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM events
WHERE event_type = 'event_12'
  AND value BETWEEN 300 AND 800
GROUP BY day
ORDER BY day
