-- ordered: true
SELECT event_type,
       count() AS event_count,
       avg(value) AS avg_value,
       max(value) AS max_value
FROM events
WHERE ts >= toDateTime('2024-01-05 00:00:00')
  AND ts < toDateTime('2024-01-25 00:00:00')
  AND value >= 750
GROUP BY event_type
ORDER BY event_type
