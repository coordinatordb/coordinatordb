-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 500
  AND u.id NOT IN (
      SELECT user_id FROM events
      WHERE ts >= toDateTime('2024-01-25 00:00:00') AND value >= 995
  )
GROUP BY u.region, e.event_type
ORDER BY region, event_type
