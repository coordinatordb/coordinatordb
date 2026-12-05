-- ordered: true
SELECT u.region AS region, e.event_type AS event_type,
       count() AS row_count, sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.user_id % 4 = 0
GROUP BY region, event_type
ORDER BY region, event_type
