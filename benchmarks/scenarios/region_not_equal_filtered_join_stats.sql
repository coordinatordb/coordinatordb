-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.event_type != 'event_00'
  AND u.region != 'region_00'
  AND e.value BETWEEN 750 AND 950
GROUP BY u.region
ORDER BY region
