-- ordered: true
SELECT count(DISTINCT e.user_id) AS unique_users,
       count(DISTINCT e.event_type) AS unique_types,
       count() AS matched_events
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE u.region IN ('region_01', 'region_02', 'region_03')
  AND e.value >= 950
