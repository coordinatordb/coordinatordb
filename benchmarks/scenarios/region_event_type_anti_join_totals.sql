-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE u.id NOT IN (
    SELECT user_id FROM events WHERE value >= 999.9
)
GROUP BY u.region, e.event_type
ORDER BY region, event_type
