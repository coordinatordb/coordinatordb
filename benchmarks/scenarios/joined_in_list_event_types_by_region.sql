-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.event_type IN ('event_00', 'event_02', 'event_04', 'event_06', 'event_08')
  AND u.region IN ('region_01', 'region_02', 'region_03', 'region_04')
GROUP BY u.region, e.event_type
ORDER BY region, event_type
