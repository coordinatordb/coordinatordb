-- ordered: true
SELECT event_type,
       count() AS event_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM events
WHERE value >= 500
  AND user_id IN (
      SELECT id FROM users WHERE region IN ('region_01', 'region_02', 'region_03', 'region_04')
  )
GROUP BY event_type
ORDER BY event_type
