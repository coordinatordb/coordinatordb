-- ordered: true
SELECT u.region AS region,
       count(DISTINCT e.user_id) AS unique_users,
       count(DISTINCT e.event_type) AS unique_types,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 900
GROUP BY u.region
ORDER BY region
