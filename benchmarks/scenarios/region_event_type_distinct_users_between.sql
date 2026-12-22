-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count(DISTINCT e.user_id) AS unique_users,
       count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value BETWEEN 800 AND 950
GROUP BY u.region, e.event_type
ORDER BY region, event_type
