-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       count(DISTINCT e.event_type) AS unique_types,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 800
GROUP BY u.region, e.user_id
ORDER BY unique_types DESC, e.user_id ASC
LIMIT 30
